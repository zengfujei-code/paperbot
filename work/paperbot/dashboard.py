#!/usr/bin/env python3
"""Small read-only dashboard for the 100 USDT paper-trading experiment."""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sqlite3
import time
from datetime import datetime,timezone
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any


DB_PATH = Path(os.getenv("DASHBOARD_DB_PATH", "/data/db/tradesv3.dryrun.sqlite"))
SIGNAL_PATH = Path(os.getenv("DASHBOARD_SIGNAL_PATH", "/data/shared/signal.json"))
EXPERIMENT_PATH = Path(os.getenv("DASHBOARD_EXPERIMENT_PATH", "/data/experiment.json"))
LOG_PATH = Path(os.getenv("DASHBOARD_LOG_PATH", "/data/logs/freqtrade.log"))
TUNING_PATH = Path(os.getenv("DASHBOARD_TUNING_PATH", "/data/shared/tuning.json"))
US_STATUS_PATH = Path(os.getenv("DASHBOARD_US_STATUS_PATH", "/data/us/status.json"))
US_PILOT_PATH = US_STATUS_PATH.with_name('pilot.json')
US_ANALYSIS_PATH = Path(os.getenv("DASHBOARD_US_ANALYSIS_PATH", "/data/us/analysis.json"))
US_MODEL_PATH = Path(os.getenv("DASHBOARD_US_MODEL_PATH", "/data/us/model.json"))
US_SHADOW_PATH = US_STATUS_PATH.with_name('shadow-regime.json')
US_MARKET_PATH = Path(os.getenv("DASHBOARD_US_MARKET_PATH", "/var/lib/paperbot-us-shadow/market.json"))
US_BROKER_ORDERS_PATH = Path(os.getenv("DASHBOARD_US_BROKER_ORDERS_PATH", "/var/lib/paperbot-us-personal-orders/orders.json"))
US_PUBLIC_ORDERS_PATH = US_STATUS_PATH.with_name('broker-orders.json')
US_HISTORY_MARKET_PATH = Path(os.getenv("DASHBOARD_US_HISTORY_MARKET_PATH", "/var/lib/paperbot-us-personal-market/market.json"))
US_ANALYSIS_MAX_SYMBOLS = 12
US_ANALYSIS_FORMULAS = frozenset(('simple-window-v1', 'regular-session-window-v1'))


def _load_json(path: Path, fallback: dict[str, Any]) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else fallback
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return fallback


def _round(value: float) -> float:
    return round(float(value), 4)


def _number(value: Any, default: Any = None) -> Any:
    try:
        return value if type(value) in (int, float) and math.isfinite(value) else default
    except OverflowError:
        return default


def _text(value: Any, default: Any = None) -> Any:
    return value[:300] if isinstance(value, str) else default


def read_snapshot(
    db_path: Path = DB_PATH,
    signal_path: Path = SIGNAL_PATH,
    experiment_path: Path = EXPERIMENT_PATH,
    log_path: Path = LOG_PATH,
    tuning_path: Path = TUNING_PATH,
    *,
    now: float | None = None,
) -> dict[str, Any]:
    now = time.time() if now is None else now
    experiment = _load_json(experiment_path, {"virtual_wallet_usdt": 100})
    signal = _load_json(signal_path, {})
    tuning = _load_json(tuning_path, {})
    initial = _number(experiment.get("virtual_wallet_usdt"), 100)
    if initial <= 0:
        initial = 100
    last_price = signal.get("features", {}).get("last_close") if isinstance(signal.get("features"), dict) else None
    last_price = _number(last_price)
    if last_price is not None and last_price <= 0:
        last_price = None
    signal_generated = _number(signal.get("generated_at"), 0)
    signal_expires = _number(signal.get("expires_at"), 0)
    signal_fresh = (0 < signal_generated < signal_expires
                    and signal_expires - signal_generated <= 1500
                    and -60 <= now - signal_generated <= 1500 and now < signal_expires)
    if type(signal.get('schema')) is int and signal.get('schema')==2:
        closed_at=_number(signal.get('data_closed_at'),0)
        received_at=_number(signal.get('data_received_at'),0)
        signal_fresh=signal_fresh and 0<closed_at<=received_at<=signal_generated and 0<=now-closed_at<=1500
    else:
        signal_fresh=False

    realized = 0.0
    unrealized = 0.0
    closed_count = 0
    wins = 0
    positions: list[dict[str, Any]] = []
    accounting_ok = False
    valuation_ok = True
    if db_path.exists():
        try:
            with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=2)) as connection:
                connection.row_factory = sqlite3.Row
                rows = connection.execute(
                    "SELECT pair,is_open,open_rate,close_profit_abs,realized_profit,stake_amount,amount,"
                    "open_date,close_date,is_short FROM trades ORDER BY id DESC"
                ).fetchall()
            for row in rows:
                if bool(row["is_open"]):
                    open_rate = float(row["open_rate"] or 0)
                    amount = float(row["amount"] or 0)
                    stake = float(row["stake_amount"] or 0)
                    if not isinstance(row["pair"], str) or not all(math.isfinite(v) for v in (open_rate, amount, stake)) or open_rate <= 0 or amount < 0 or stake < 0:
                        raise ValueError("invalid position accounting")
                    current_profit = None
                    mark_ok = signal_fresh and last_price is not None and signal.get("pair") == row["pair"]
                    if mark_ok:
                        current_profit = amount * ((open_rate - last_price) if bool(row["is_short"]) else (last_price - open_rate))
                        if not math.isfinite(current_profit):
                            raise ValueError("position valuation overflow")
                        unrealized += current_profit
                    else:
                        valuation_ok = False
                    positions.append(
                        {
                            "pair": row["pair"],
                            "open_rate": _round(open_rate),
                            "current_rate": _round(last_price) if mark_ok else None,
                            "stake": _round(stake),
                            "profit": _round(current_profit) if current_profit is not None else None,
                            "opened_at": _text(row["open_date"]),
                        }
                    )
                else:
                    profit = row["close_profit_abs"]
                    if profit is None:
                        profit = row["realized_profit"]
                    if profit is None:
                        raise ValueError("closed trade profit unavailable")
                    profit = float(profit)
                    if not math.isfinite(profit):
                        raise ValueError("invalid realized accounting")
                    realized += profit
                    closed_count += 1
                    wins += int(profit > 0)
            accounting_ok = True
        except (OSError, sqlite3.Error, ValueError, TypeError, OverflowError):
            pass

    profit = realized + unrealized
    equity = initial + profit
    if not all(math.isfinite(v) for v in (realized, unrealized, profit, equity)):
        accounting_ok = False
    valuation_ok = valuation_ok and accounting_ok
    try:
        log_fresh = 0 <= now - log_path.stat().st_mtime <= 150
        with log_path.open("rb") as handle:
            handle.seek(max(0, log_path.stat().st_size - 8192))
            log_tail = handle.read(8192).decode("utf-8", errors="ignore")
        bot_running = log_fresh and "state='RUNNING'" in log_tail
    except OSError:
        bot_running = False
    ai_ok = signal_fresh and signal.get("status") == "ok"
    public_action=signal.get('action') if ai_ok and signal.get('action') in ('buy','sell','hold') else 'hold'
    public_reason={'buy':'量化与模型建议买入，仍需交易风控确认。',
                   'sell':'量化与模型建议退出，仍需交易风控确认。',
                   'hold':'继续观望，等待符合条件的模拟信号。'}[public_action] if ai_ok else '等待新鲜行情和有效模型结果。'
    optimizer_status=tuning.get('status')
    if optimizer_status not in ('collecting_data','stable','adapted','awaiting_validation'):
        optimizer_status='unavailable'
    if not accounting_ok:
        system_status = "成交数据不可用 · 盈亏待核验"
    elif not valuation_ok:
        system_status = "行情过期或缺失 · 估值待核验"
    elif bot_running and ai_ok:
        system_status = "正常运行"
    elif bot_running:
        system_status = "运行中 · AI 暂时观望"
    else:
        system_status = "等待服务恢复"

    return {
        "system_status": system_status,
        "bot_running": bot_running,
        "ai_ok": ai_ok,
        "accounting_ok": accounting_ok,
        "valuation_ok": valuation_ok,
        "initial_balance": _round(initial),
        "equity": _round(equity) if valuation_ok else None,
        "profit_abs": _round(profit) if valuation_ok else None,
        "return_pct": _round(profit / initial * 100 if initial else 0) if valuation_ok else None,
        "realized_profit": _round(realized) if accounting_ok else None,
        "unrealized_profit": _round(unrealized) if valuation_ok else None,
        "open_count": len(positions) if accounting_ok else None,
        "closed_count": closed_count if accounting_ok else None,
        "wins": wins if accounting_ok else None,
        "win_rate": _round(wins / closed_count * 100 if closed_count else 0) if accounting_ok else None,
        "positions": positions if accounting_ok else [],
        "last_price": _round(last_price) if last_price and signal_fresh else None,
        "signal": {
            "action": public_action,
            "confidence": max(0, min(1, _number(signal.get("confidence"), 0))) if ai_ok else 0,
            "reason": public_reason,
            "status": 'ok' if ai_ok else 'waiting',
            "generated_at": _text(signal.get("generated_at_utc")),
        },
        "optimizer": {
            "status": optimizer_status,
            "sample_size": max(0, int(_number(tuning.get("sample_size"), 0))),
            "minimum_samples": max(1, int(_number(tuning.get("minimum_samples"), 6))),
            "revision": max(0, int(_number(tuning.get("revision"), 0))),
            "buy_confidence": max(0.64, min(0.82, _number(tuning.get("buy_confidence"), 0.68))),
            "reason": '参数需要独立验证，交易样本不等于策略优势。',
        },
        "started_at": _text(experiment.get("started_at")),
        "ends_at": _text(experiment.get("ends_at")),
        "updated_at": now,
    }


def _read_us_shadow_json(path):
    if path.is_symlink():
        raise ValueError('shadow projection link refused')
    with path.open('rb') as handle:
        raw=handle.read(65537)
    if len(raw)>65536:
        raise ValueError('shadow projection size limit')
    def pairs(items):
        result={}
        for key,value in items:
            if key in result:
                raise ValueError('duplicate shadow key')
            result[key]=value
        return result
    def invalid(_):
        raise ValueError('nonfinite shadow number')
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=invalid)


def _market_bars(rows, ends, last, *, contiguous=True):
    minimum=2 if contiguous else 1
    if not isinstance(rows,list) or not minimum<=len(rows)<=26:
        return None
    previous=None
    for row in rows:
        if not isinstance(row,list) or len(row)!=6 or any(_number(value) is None for value in row):
            return None
        at,opened,high,low,close,volume=row
        if (not 0<at<=ends or previous is not None and
                (at-previous!=900 if contiguous else at<=previous or (at-previous)%900!=0)
                or not 0<low<=min(opened,close)<=max(opened,close)<=high<=1e6
                or not 0<=volume<=1e12):
            return None
        previous=at
    return rows if previous==ends and rows[-1][4]==last else None


def _read_history_market(path, *, now):
    try:
        value=_read_us_shadow_json(path)
        generated=_number(value.get('generated_at'));series=value.get('series')
        if (value.get('schema')!=1 or value.get('mode')!='paper' or value.get('source')!='alpaca_iex'
                or value.get('status')!='ok' or value.get('interval_seconds')!=900
                or generated is None or not 0<=now-generated<=900
                or not isinstance(series,dict) or len(series)>12):
            return {}
        clean={}
        for symbol,entry in series.items():
            if not re.fullmatch(r'[A-Z][A-Z0-9.\-/]{0,19}',symbol) or not isinstance(entry,dict):
                continue
            start=_number(entry.get('session_opens_at'));end=_number(entry.get('session_closes_at'))
            day=entry.get('session_date');rows=entry.get('bars')
            if (start is None or end is None or not 0<end-start<=26*900 or not 0<=generated-start<=11*86400
                    or not isinstance(day,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',day)
                    or not isinstance(rows,list) or not rows or not isinstance(rows[-1],list) or len(rows[-1])!=6):
                continue
            if datetime.fromtimestamp(start,timezone.utc).date().isoformat()!=day:
                continue
            last=_number(rows[-1][0])
            if last is None or last>min(generated,end):
                continue
            bars=_market_bars(rows,last,rows[-1][4],contiguous=False)
            if bars and all(900<=bar[0]-start and (bar[0]-start)%900==0 for bar in bars):
                clean[symbol]=dict(session_date=day,bars=bars)
        return clean
    except (OSError,ValueError,TypeError,AttributeError):
        return {}


def _attach_market_bars(path, rows, digest, generated):
    try:
        value=_read_us_shadow_json(path)
        series=value.get('series')
        if (value.get('schema')!=1 or value.get('analysis_sha256')!=digest
                or value.get('analysis_generated_at')!=generated or not isinstance(series,dict) or len(series)>3):
            return
        for row in rows:
            if row['features'] is not None:
                bars=_market_bars(series.get(row['symbol']),row['bar_ends_at'],row['features']['last_price_usd'])
                if bars is not None:
                    row['bars']=bars
    except (OSError,ValueError,TypeError,AttributeError):
        return


def read_us_analysis(path: Path = US_ANALYSIS_PATH, *, now: float | None = None, market_path: Path | None = None):
    now=time.time() if now is None else now
    fallback=dict(status='unavailable',generated_at=None,analysis_started_at=None,decisions=[],
                  model_status='not_configured',execution_enabled=False)
    try:
        value=_read_us_shadow_json(path)
        at=_number(value.get('generated_at'));started=_number(value.get('analysis_started_at'));digest=value.get('audit_sha256')
        if (value.get('schema')!=1 or value.get('mode')!='paper' or value.get('phase')!='shadow'
                or value.get('execution_enabled') is not False or value.get('model_status')!='not_configured'
                or at is None or not 0<=now-at<=75 or started is None or not 0<started<=at
                or not isinstance(digest,str) or not re.fullmatch('[0-9a-f]{64}',digest)
                or value.get('status') not in ('analyzing','market_closed')): return fallback
        rows=value.get('decisions');clean=[]
        if (not isinstance(rows,list) or len(rows)>US_ANALYSIS_MAX_SYMBOLS
                or (value['status']=='market_closed' and rows)): return fallback
        for row in rows:
            symbol=row['symbol'];generated=_number(row.get('generated_at'));ends=_number(row.get('bar_ends_at'))
            if (not isinstance(symbol,str) or not re.fullmatch(r'[A-Z][A-Z0-9.\-/]{0,19}',symbol)
                    or generated is None or not 0<=at-generated<=1020 or ends is None or not 0<ends<=generated
                    or type(row.get('entry_candidate')) is not bool or type(row.get('exit_candidate')) is not bool
                    or row.get('final_action')!='hold' or row.get('reason') not in
                    ('rules_evaluated','insufficient_bars','input_unavailable','invalid_or_stale_bars')
                    or row.get('vetoes')!=['strategy_not_accepted','execution_not_enabled','model_not_configured']): return fallback
            features=row.get('features');output=None
            if row['reason']=='rules_evaluated':
                if not 0<=now-ends<=1020 or not 0<=generated-ends<=1020: return fallback
                if not isinstance(features,dict): return fallback
                names=('last_price_usd','sma_fast_usd','sma_slow_usd','rsi_sma','momentum_fraction','volatility_15m_fraction','volume_ratio')
                output={k:_number(features.get(k)) for k in names}
                if (any(v is None or abs(v)>1e6 for v in output.values()) or any(output[k]<=0 for k in names[:3])
                        or not 0<=output['rsi_sma']<=100 or output['momentum_fraction']<=-1
                        or output['volatility_15m_fraction']<0 or output['volume_ratio']<0
                        or features.get('interval_seconds')!=900 or features.get('volatility_annualized') is not False
                        or features.get('formula_version') not in US_ANALYSIS_FORMULAS): return fallback
            elif features is not None or row['entry_candidate'] or row['exit_candidate']: return fallback
            clean.append(dict(symbol=symbol,generated_at=generated,bar_ends_at=ends,features=output,
                entry_candidate=row['entry_candidate'],exit_candidate=row['exit_candidate'],final_action='hold',
                reason=row['reason'],vetoes=list(row['vetoes'])))
        if len({r['symbol'] for r in clean})!=len(clean): return fallback
        if market_path is not None:
            _attach_market_bars(market_path,clean,digest,at)
        return dict(status=value['status'],generated_at=at,analysis_started_at=started,decisions=clean,
                    model_status='not_configured',execution_enabled=False)
    except (OSError,TypeError,ValueError,KeyError,OverflowError,AttributeError): return fallback


def read_us_model(path: Path = US_MODEL_PATH, *, now: float | None = None):
    now=time.time() if now is None else now
    fallback=dict(status='unavailable',generated_at=None,decisions=[],execution_enabled=False,
                  attempts_today=None,daily_limit=500)
    try:
        if path.is_symlink(): return fallback
        with path.open('rb') as handle: raw=handle.read(16385)
        if len(raw)>16384: return fallback
        def pairs(items):
            result={}
            for k,v in items:
                if k in result: raise ValueError('duplicate model key')
                result[k]=v
            return result
        def invalid(v): raise ValueError('invalid model number')
        value=json.loads(raw,object_pairs_hook=pairs,parse_constant=invalid)
        at=_number(value.get('generated_at'));count=value.get('attempts_today');rows=value.get('decisions');clean=[]
        statuses=('reviewed','waiting_for_new_bar','market_closed','input_unavailable','rate_limited',
                  'budget_exhausted','model_unavailable')
        if (value.get('schema')!=1 or value.get('mode')!='paper' or value.get('phase')!='model_assistance'
                or value.get('execution_enabled') is not False or at is None or not 0<=now-at<=75
                or value.get('status') not in statuses or type(count) is not int or not 0<=count<=500
                or value.get('daily_limit')!=500 or value.get('hourly_limit')!=20 or value.get('min_interval_seconds')!=60
                or not isinstance(rows,list) or len(rows)>3): return fallback
        digest=value.get('audit_sha256')
        if rows and (not isinstance(digest,str) or not re.fullmatch('[0-9a-f]{64}',digest)): return fallback
        for row in rows:
            symbol=row['symbol'];ends=_number(row.get('bar_ends_at'));reviewed=_number(row.get('reviewed_at'))
            reason=row['reason'];model=row['model'];vetoes=row['vetoes'];current=row.get('input_current_at_review')
            if (not isinstance(symbol,str) or not re.fullmatch(r'[A-Z][A-Z0-9.\-/]{0,19}',symbol)
                    or ends is None or reviewed is None or not 0<ends<=reviewed<=at or not 0<=now-reviewed<=86400
                    or row['context'] not in ('historical_review','closed_bar_review') or type(current) is not bool
                    or (current and reviewed-ends>1020) or row.get('signal_usable') is not False
                    or row.get('final_action')!='hold' or row['action'] not in ('buy','sell','hold')
                    or vetoes not in (['strategy_not_accepted','execution_not_enabled'],
                                     ['strategy_not_accepted','execution_not_enabled','model_outside_candidate'])
                    or not isinstance(reason,str) or not 1<=len(reason)<=240 or reason!=reason.strip()
                    or any(ord(c)<32 or c in '<>' for c in reason)
                    or re.search(r'(?i)sk-|https?://|bearer|password|api.?key|secret|token|[A-Za-z0-9_\-]{32,}',reason)
                    or not isinstance(model,str) or not re.fullmatch(r'(?i)deepseek[A-Za-z0-9._-]{1,80}',model)
                    or re.search(r'(?i)sk-|bearer',model)): return fallback
            clean.append(dict(symbol=symbol,bar_ends_at=ends,reviewed_at=reviewed,reason=reason,model=model,
                action=row['action'],context=row['context'],signal_usable=False,input_current_at_review=current,
                current_at_display=current and row['context']=='closed_bar_review' and 0<=now-ends<=1020,
                final_action='hold',vetoes=list(vetoes)))
        if len({r['symbol'] for r in clean})!=len(clean): return fallback
        return dict(status=value['status'],generated_at=at,decisions=clean,execution_enabled=False,
                    attempts_today=count,daily_limit=500)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError): return fallback


def _us_details(value, generated, account_at, digest, now, max_age=75):
    if (value.get('details_ok') is not True or account_at is None or not account_at<=generated<=now
            or now-account_at>max_age or not isinstance(digest,str) or not re.fullmatch('[0-9a-f]{64}',digest)):
        return {}
    counts=[value.get(n) for n in ('positions_count','open_orders_count')]
    holdings=value.get('holdings');trades=value.get('recent_trades')
    if (any(type(n) is not int or not 0<=n<=1000 for n in counts) or not isinstance(holdings,list)
            or len(holdings)!=min(counts[0],20) or not isinstance(trades,list) or len(trades)>20
            or type(value.get('holdings_limited')) is not bool or value['holdings_limited']!=(counts[0]>20)
            or type(value.get('history_window_limited')) is not bool): return {}
    clean_holdings=[];clean_trades=[]
    try:
        for row in holdings:
            symbol=row['symbol']
            if not isinstance(symbol,str) or not re.fullmatch(r'[A-Z][A-Z0-9.\-/]{0,19}',symbol): return {}
            fields=('quantity','average_cost_usd','reference_price_usd','unrealized_usd')
            numbers={name:_number(row.get(name)) for name in fields}
            if (any(n is None or abs(n)>1e12 for n in numbers.values())
                    or any(not 0<numbers[n]<=1000000 for n in fields[:3])): return {}
            clean_holdings.append(dict(symbol=symbol,**numbers))
        if len({r['symbol'] for r in clean_holdings})!=len(clean_holdings): return {}
        for row in trades:
            symbol=row['symbol'];qty=_number(row.get('quantity'));price=_number(row.get('average_price_usd'));at=_number(row.get('reported_at'))
            if (not isinstance(symbol,str) or not re.fullmatch(r'[A-Z][A-Z0-9.\-/]{0,19}',symbol)
                    or qty is None or price is None or not 0<qty<=1000000 or not 0<price<=1000000
                    or at is None or not 0<at<=generated or row.get('side') not in ('buy','sell')
                    or row.get('status') not in ('filled','partially_filled')
                    or row.get('time_kind') not in (('filled_at','updated_at') if row['status']=='filled' else ('updated_at',))): return {}
            clean_trades.append(dict(symbol=symbol,side=row['side'],quantity=qty,average_price_usd=price,
                reported_at=at,time_kind=row['time_kind'],status=row['status']))
    except (KeyError,TypeError,ValueError): return {}
    return dict(details_ok=True,holdings=clean_holdings,recent_trades=clean_trades,
        positions_count=counts[0],open_orders_count=counts[1],holdings_limited=value['holdings_limited'],
        history_window_limited=value['history_window_limited'])


def _us_open_orders(value, count, generated):
    """Display only bounded fields from a verified paper order snapshot."""
    if count==0:
        return []
    rows=value.get('open_orders')
    if not isinstance(rows,list) or len(rows)!=min(count,20):
        return None
    statuses=('open','new','accepted','pending_new','accepted_for_bidding','partially_filled',
              'pending_cancel','pending_replace','done_for_day','suspended','calculated','stopped')
    result=[]
    try:
        for row in rows:
            symbol=row['symbol'];side=row['side'];kind=row['kind'];qty=row['quantity'];filled=row['filled_quantity']
            at=_number(row.get('updated_at'));status=row['status'];tif=row['time_in_force']
            if (not isinstance(symbol,str) or not re.fullmatch(r'[A-Z][A-Z0-9.\-/]{0,19}',symbol)
                    or side not in ('buy','sell') or type(qty) is not int or type(filled) is not int
                    or not 0<=filled<qty<=1000000 or at is None or not 0<at<=generated
                    or status not in statuses or tif not in ('day','gtc')
                    or (status=='partially_filled' and not filled)):
                return None
            limit=_number(row.get('limit_price_usd'));stop=_number(row.get('stop_price_usd'))
            valid_limit=(kind=='limit' and limit is not None and 0<limit<=1000000
                         and row.get('stop_price_usd') is None)
            valid_stop=(kind=='stop' and side=='sell' and stop is not None and 0<stop<=1000000
                        and row.get('limit_price_usd') is None)
            if not (valid_limit or valid_stop):
                return None
            result.append(dict(symbol=symbol,side=side,kind=kind,quantity=qty,filled_quantity=filled,status=status,
                               time_in_force=tif,limit_price_usd=limit,stop_price_usd=stop,updated_at=at))
    except (KeyError,TypeError,AttributeError):
        return None
    return result


def _read_broker_open_orders(path, *, now):
    try:
        value=_read_us_shadow_json(path)
        at=_number(value.get('observed_at'));count=value.get('open_orders_count')
        rows=value.get('open_orders')
        if (value.get('schema')!=1 or value.get('mode')!='paper' or value.get('source')!='alpaca_paper'
                or value.get('status')!='ok' or at is None or not 0<=now-at<=120
                or type(count) is not int or not 0<=count<500
                or not isinstance(rows,list) or len(rows)!=min(count,20)):
            return None
        clean=_us_open_orders(value,count,at)
        if clean is not None:
            return dict(observed_at=at,count=count,orders=clean)
    except (OSError,ValueError,TypeError,AttributeError):
        return None
    return None


def read_us_shadow_regime(path: Path = US_SHADOW_PATH, *, now: float | None = None) -> dict[str, Any]:
    fallback=dict(status='unavailable',generated_at=None,model_status=None,settled_cohorts=None,
        pending_cohorts=None,calibration_days=[],selection_days=[],policies=None)
    now=time.time() if now is None else now
    try:
        value=_read_us_shadow_json(path)
        generated=_number(value.get('generated_at'))
        regime=value.get('regime_selection')
        settled=value.get('settled_cohorts');pending=value.get('pending_cohorts')
        if (value.get('schema')!=1 or value.get('mode')!='paper'
                or value.get('execution_enabled') is not False or value.get('source_ready') is not True
                or value.get('status') not in ('collecting','selected','evaluated')
                or generated is None or not 0<=now-generated<=900
                or type(settled) is not int or type(pending) is not int
                or not 0<=settled<=100000 or not 0<=pending<=1000
                or not isinstance(regime,dict)
                or regime.get('model_status') not in ('waiting_for_first_cohort','awaiting_history',
                    'calibrating','selecting','selected','insufficient_support')
                or not isinstance(regime.get('calibration_days'),list)
                or not isinstance(regime.get('selection_days'),list)
                or len(regime['calibration_days'])>8 or len(regime['selection_days'])>8):
            return fallback
        days=[]
        for row in regime['calibration_days']+regime['selection_days']:
            if not isinstance(row,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',row): return fallback
        policies={}
        for name in ('reference','aggressive'):
            item=value.get('policies',{}).get(name)
            if not isinstance(item,dict): return fallback
            sampled=item.get('sampled_entries');scenarios=item.get('scenarios')
            if (type(sampled) is not int or not 0<=sampled<=100000
                    or not isinstance(scenarios,dict)): return fallback
            clean={}
            for bps in ('2','10'):
                row=scenarios.get(bps)
                if not isinstance(row,dict): return fallback
                net=_number(row.get('net_pnl_usd'));cost=_number(row.get('cost_usd'))
                if (net is None or cost is None or abs(net)>1e12 or not 0<=cost<=1e12): return fallback
                clean[bps]=dict(net_pnl_usd=net,cost_usd=cost)
            policies[name]=dict(sampled_entries=sampled,scenarios=clean)
        return dict(status=value['status'],generated_at=generated,model_status=regime['model_status'],
            settled_cohorts=settled,pending_cohorts=pending,
            calibration_days=list(regime['calibration_days']),selection_days=list(regime['selection_days']),
            policies=policies)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError):
        return fallback


def read_us_pilot(path: Path = US_PILOT_PATH, *, now: float | None = None,
                  market_path: Path | None = None) -> dict[str, Any]:
    now=time.time() if now is None else now
    result=dict(mode='paper',phase='experimental_pilot',execution_enabled=False,capital_usd=10000,
        formal_strategy_accepted=False,system_status='试运行状态待核验',accounting_ok=False,
        account_snapshot_current=False,account_observed_at=None,
        equity_usd=None,cash_usd=None,profit_usd=None,return_pct=None,positions_count=None,open_orders_count=None,
        observed_at=None,observing_started_at=None,paper_started_at=None,details_ok=False,
        holdings=[],recent_trades=[],open_orders=None,holdings_limited=False,history_window_limited=False,
        analysis=read_us_analysis(now=now,market_path=market_path),model=read_us_model(now=now),
        research=read_us_shadow_regime(now=now),
        scan=read_us_snapshot(US_STATUS_PATH,now=now,pilot_path=None)['scan'])
    def read(target):
        if target.is_symlink():raise ValueError('projection link refused')
        with target.open('rb') as handle:raw=handle.read(65537)
        if len(raw)>65536:raise ValueError('projection too large')
        def pairs(items):
            data={}
            for k,v in items:
                if k in data:raise ValueError('duplicate field')
                data[k]=v
            return data
        return json.loads(raw,object_pairs_hook=pairs,parse_constant=lambda v:(_ for _ in ()).throw(ValueError('nonfinite')))
    try:
        value=read(path);pulse=read(path.with_name('heartbeat.json'))
        generated=_number(value.get('generated_at'));beat=_number(pulse.get('generated_at'))
        if (value.get('schema')!=1 or value.get('mode')!='paper' or value.get('phase')!='experimental_pilot'
                or value.get('capital_usd')!=10000 or value.get('formal_strategy_accepted') is not False
                or value.get('live_authorized') is not False or pulse.get('mode')!='paper'
                or generated is None or not 0<=now-generated<=1000
                or beat is None or not 0<=now-beat<=75):return result
        status=value.get('status');statuses=dict(market_closed='模拟试运行｜休市待开盘',
            observing_signal='模拟试运行｜分析观望',entry_submitted='模拟入场委托已提交',
            entry_not_sent='模拟委托未发送',risk_veto='风控否决｜继续观望',waiting_for_model='等待新的模型复核',
            inputs_unavailable='行情待更新｜暂停新单',signal_already_processed='本条信号已处理',
            daily_entry_limit='达到当日入场次数限制',close_requested='模拟退出处理中',close_recovery='模拟订单恢复处理中',
            protection_repair_dispatched='模拟保护委托已发送',protection_repair_not_sent='保护委托未发送｜等待核验',
            protection_repair_unknown='保护委托结果未知｜正在核验',account_loss_limit='账户亏损限制｜暂停开仓',
            trial_complete='模拟试运行期限已结束｜继续管理已有订单',orders_halted='已暂停下单',
            reconciliation_pending='账户或订单核验中',cycle_unavailable='本轮检查失败｜等待重试',
            authorization_unavailable='试运行授权待核验',continuity_unavailable='账本连续性待核验',
            strategy_changed='策略版本待核验',whole_share_budget='整股价格超出试验额度')
        if status not in statuses:return result
        if (status=='reconciliation_pending'
                and value.get('reasons')==['native_protection_out_of_session_exposure']):
            statuses[status]='模拟试运行｜休市，保护单待开盘核验'
        result.update(system_status=statuses[status],observed_at=generated,
            execution_enabled=value.get('execution_enabled') is True and status not in (
                'authorization_unavailable','continuity_unavailable','strategy_changed','cycle_unavailable'),
            pilot_status=status)
        daily_limit=value.get('max_daily_entries')
        if type(daily_limit) is int and 1<=daily_limit<=20:
            result['daily_entry_limit']=daily_limit
        started=_number(value.get('started_at'))
        if started is not None and 0<started<=generated:result.update(observing_started_at=started,paper_started_at=started)
        current=value.get('accounting_ok') is True
        account=value if current else value.get('last_verified_account')
        if not isinstance(account,dict): return result
        positions_count=account.get('positions_count')
        account_at=_number(account.get('account_observed_at'))
        if current and account_at is None: account_at=generated
        if type(positions_count) is not int or account_at is None or not 0<account_at<=generated: return result
        # Reuse the existing explicit financial/stock allowlist. This is the
        # last verified book observation, labelled with its real timestamp.
        details=_us_details({**value,**account,'details_ok':True,'holdings_limited':positions_count>20,
            'history_window_limited':False},generated,account_at,'a'*64,generated,max_age=600)
        fields=('equity_usd','cash_usd','profit_usd','return_pct')
        numbers={n:_number(account.get(n)) for n in fields}
        good=(details.get('details_ok') is True
            and all(v is not None and abs(v)<=1e12 for v in numbers.values())
            and abs(numbers['equity_usd']-10000-numbers['profit_usd'])<.011
            and abs(numbers['profit_usd']/100-numbers['return_pct'])<.000001
            and abs(numbers['cash_usd']+sum(h['quantity']*h['reference_price_usd'] for h in details['holdings'])-numbers['equity_usd'])<.011)
        if good:
            result.update(numbers,accounting_ok=True,account_snapshot_current=current,
                account_observed_at=account_at,**details)
            result['open_orders']=_us_open_orders(account,details['open_orders_count'],account_at)
        return result
    except (OSError,ValueError,TypeError,KeyError,OverflowError):return result


def read_us_snapshot(path: Path = US_STATUS_PATH, *, now: float | None = None,
                     pilot_path: Path | None = US_PILOT_PATH, market_path: Path | None = None) -> dict[str, Any]:
    now=time.time() if now is None else now
    if pilot_path is not None and (pilot_path.exists() or pilot_path.is_symlink()):return read_us_pilot(pilot_path,now=now,market_path=market_path)
    result=dict(mode='paper',phase='observing',execution_enabled=False,capital_usd=10000,
        system_status='状态暂时不可用',accounting_ok=False,equity_usd=None,cash_usd=None,
        profit_usd=None,return_pct=None,positions_count=None,open_orders_count=None,
        observed_at=None,observing_started_at=None,paper_started_at=None,
        details_ok=False,holdings=[],recent_trades=[],open_orders=None,holdings_limited=False,history_window_limited=False,
        analysis=read_us_analysis(now=now,market_path=market_path),model=read_us_model(now=now),
        scan=dict(status='unavailable',as_of=None,pool_size=None,checked_count=None,candidate_count=None))
    try:
        if path.is_symlink(): return result
        with path.open('rb') as handle: raw=handle.read(65537)
        if len(raw)>65536: return result
        def pairs(items):
            value={}
            for key,item in items:
                if key in value: raise ValueError('duplicate projection key')
                value[key]=item
            return value
        def constant(value): raise ValueError('nonfinite projection')
        value=json.loads(raw,object_pairs_hook=pairs,parse_constant=constant)
        if (not isinstance(value,dict) or type(value.get('schema')) is not int or value['schema']!=1
                or value.get('mode')!='paper' or value.get('currency')!='USD'
                or type(value.get('capital_usd')) is not int or value['capital_usd']!=10000
                or value.get('phase')!='observing' or value.get('execution_enabled') is not False
                or value.get('paper_started_at') is not None): return result
        generated=_number(value.get('generated_at'));account_at=_number(value.get('account_received_at'))
        if generated is None or not 0<=now-generated<=75: return result
        result['observed_at']=generated
        started=_number(value.get('observing_started_at'))
        if started is not None and 0<started<=generated: result['observing_started_at']=started
        statuses=dict(observing='观察运行中',account_unreconciled='账户待核验',
                      account_unavailable='账户连接待恢复',audit_unavailable='记录异常，盈亏待核验')
        result['system_status']=statuses.get(value.get('status'),'状态暂时不可用')
        fields=('equity_usd','cash_usd','profit_usd','return_pct','positions_count','open_orders_count')
        numbers={name:_number(value.get(name)) for name in fields}
        digest=value.get('audit_sha256')
        details=_us_details(value,generated,account_at,digest,now)
        healthy=(value.get('accounting_ok') is True and value.get('status')=='observing'
            and details.get('details_ok') is True and not details['recent_trades'] and not details['history_window_limited']
            and account_at is not None and account_at<=generated and 0<=now-account_at<=75
            and isinstance(digest,str) and re.fullmatch('[0-9a-f]{64}',digest)
            and all(number is not None for number in numbers.values())
            and numbers['equity_usd']==numbers['cash_usd']==10000
            and numbers['profit_usd']==numbers['return_pct']==numbers['positions_count']==numbers['open_orders_count']==0)
        if healthy: result.update(numbers,accounting_ok=True)
        else: result['system_status']='盈亏待核验' if value.get('status')=='observing' else result['system_status']
        result.update(details)
        scan=value.get('scan')
        if isinstance(scan,dict):
            at=_number(scan.get('as_of'));pool=scan.get('pool_size');checked=scan.get('checked_count');candidates=scan.get('candidate_count')
            if (scan.get('status') in ('ok','market_closed') and at is not None and at<=generated and 0<=now-at<=180
                    and all(type(n) is int for n in (pool,checked,candidates))
                    and 0<=candidates<=checked<=min(100,pool) and 0<pool<=20000
                    and (scan['status']!='market_closed' or checked==candidates==0)):
                result['scan']=dict(status=scan['status'],as_of=at,pool_size=pool,checked_count=checked,candidate_count=candidates)
        return result
    except (OSError,ValueError,TypeError,OverflowError): return result


US_PAGE = r"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Paperbot · 美股模拟看板</title>
<style>
:root {
  color-scheme: dark; --bg:#0b1220; --panel:#111c2d; --raised:#162338; --line:#283950;
  --ink:#edf3ff; --muted:#a7b6cb; --accent:#9abaff; --up:#67dfb3; --down:#ff9ba8; --warn:#f1cd83;
  font-family:"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;
}
* {box-sizing:border-box}
body {margin:0;background:var(--bg);color:var(--ink);font-size:14px;line-height:1.55}
button,a {font:inherit;color:inherit}
button {cursor:pointer}
button:focus-visible,a:focus-visible,[tabindex]:focus-visible {outline:2px solid var(--accent);outline-offset:3px}
button:disabled {opacity:.65;cursor:wait}
a {text-decoration:none}
h1,h2,h3,p,dl,dd {margin:0}
.wrap {width:min(1440px,calc(100% - 64px));margin:auto}
.top {background:#101a2a;border-bottom:1px solid var(--line)}
.top .wrap {display:flex;align-items:center;min-height:64px;gap:36px}
.brand {display:flex;align-items:center;gap:10px;font-size:19px;font-weight:700;white-space:nowrap;letter-spacing:-.02em}
.brand-mark {display:grid;place-items:center;width:33px;height:33px;border-radius:7px;background:#b5caff;color:#14234b}
nav {display:flex;align-items:center;gap:23px;color:var(--muted);white-space:nowrap}
nav a:hover {color:var(--ink)}
.top-right {margin-left:auto;display:flex;gap:12px;align-items:center;white-space:nowrap}
.tag {display:inline-flex;align-items:center;gap:7px;padding:4px 9px;border:1px solid var(--line);border-radius:5px;color:var(--accent);font-size:12px;font-weight:600}
.refresh {padding:7px 12px;border:1px solid #435b82;border-radius:5px;background:var(--raised)}
.refresh:hover {background:#213657}
main.wrap {padding:28px 0 34px}
section[id] {scroll-margin-top:20px}
.heading {display:flex;align-items:flex-end;justify-content:space-between;gap:14px;margin-bottom:19px}
.heading h1 {font-size:clamp(25px,3.5vw,37px);letter-spacing:-.035em;line-height:1.15;margin-bottom:7px}
.muted,.hint {color:var(--muted)}
.hint {font-size:12px}
.status-strip {display:flex;justify-content:space-between;gap:12px;align-items:center;background:#14243a;border:1px solid #2f4a71;border-left:3px solid var(--accent);border-radius:5px;padding:10px 13px;margin-bottom:15px}
.status-strip[data-health="warning"] {border-left-color:var(--warn)}
.status-strip[data-health="error"] {border-left-color:var(--down)}
.status-text {display:flex;align-items:center;gap:10px}
.status-dot {width:8px;height:8px;border-radius:50%;background:var(--accent);flex:none}
[data-health="warning"] .status-dot {background:var(--warn)}
[data-health="error"] .status-dot {background:var(--down)}
.metrics {display:grid;grid-template-columns:1.4fr 1.2fr 1.15fr .92fr .86fr .92fr;margin-bottom:21px;border:1px solid var(--line);border-radius:8px;overflow:hidden;background:var(--panel)}
.kpi {padding:14px 15px;min-width:0}
.kpi + .kpi {border-left:1px solid var(--line)}
.kpi.primary {background:#192942}
.kpi dt,.stat dt {color:var(--muted);font-size:12px}
.kpi dd {font-size:clamp(17px,2vw,27px);font-weight:690;line-height:1.25;margin-top:7px;overflow-wrap:anywhere}
.number,dd,td {font-variant-numeric:tabular-nums}
.positive {color:var(--up)} .negative {color:var(--down)}
.workspace {display:grid;grid-template-columns:minmax(0,1.65fr) minmax(300px,1fr);gap:17px;align-items:start}
.analysis-column {display:grid;gap:17px;min-width:0}
.panel {background:var(--panel);border:1px solid var(--line);border-radius:8px;min-width:0}
.panel-head {display:flex;align-items:flex-start;justify-content:space-between;gap:12px;padding:15px 17px 12px;border-bottom:1px solid var(--line)}
.panel-head h2 {font-size:17px;font-weight:650;margin-bottom:2px}
.panel-body {padding:14px 17px 17px}
.tickers {display:flex;flex-wrap:wrap;gap:7px;min-height:23px;margin-bottom:12px}
.ticker {padding:4px 10px;border:1px solid var(--line);border-radius:5px;background:transparent;color:var(--muted);font-weight:650}
.ticker-name {margin-left:6px;font-size:12px;font-weight:500}
.ticker:hover {background:var(--raised);color:var(--ink)}
.ticker[aria-pressed="true"] {background:#233a61;border-color:#597ab8;color:var(--ink)}
.quote {display:flex;justify-content:space-between;gap:10px;align-items:center;background:#0e1727;border:1px solid var(--line);border-radius:6px;padding:11px 13px;margin-bottom:11px}
.quote-title {font-size:13px;color:var(--accent);font-weight:650}
.quote-value {font-size:28px;font-weight:690;letter-spacing:-.02em;line-height:1.25}
.quote-meta {text-align:right;max-width:250px}
.profile {padding:9px 11px;margin-bottom:11px;border-left:2px solid #597ab8;background:#152339;border-radius:0 5px 5px 0}
.profile-head {display:flex;gap:6px 12px;align-items:baseline;flex-wrap:wrap}
.profile-head strong {font-size:13px;color:var(--ink)}
.profile p {font-size:12px;color:var(--muted);margin-top:4px}
.profile-source {margin-left:auto;color:var(--accent);font-size:12px;text-decoration:underline;text-underline-offset:2px}

.chart {margin:0 0 12px;border:1px solid var(--line);border-radius:6px;background:#0e1727;padding:10px}
.chart figcaption {display:flex;justify-content:space-between;align-items:center;gap:8px;color:var(--muted);font-size:12px}
.chart figcaption strong {color:var(--ink);font-size:13px}
.chart svg {display:block;width:100%;height:auto;overflow:visible;margin:3px 0}
.chart svg[hidden] {display:none}
.chart svg text {fill:var(--muted);font:16px "Segoe UI","Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums}
.chart .axis {stroke:#2b3a50;stroke-width:1}
.chart .candle-up {stroke:var(--up);fill:var(--up)}
.chart .candle-down {stroke:var(--down);fill:var(--down)}
.chart .volume {opacity:.45}
.chart .selected-bar {fill:#9abaff22}
.chart-bottom {display:flex;justify-content:space-between;align-items:center;gap:8px}
.chart-bottom p {font-size:12px;color:var(--muted);overflow-wrap:anywhere}
.chart-controls {display:flex;gap:5px;flex:none}
.chart-controls[hidden] {display:none}
.chart-controls button {border:1px solid var(--line);background:var(--raised);border-radius:4px;padding:4px 8px}
.chart-controls button:disabled {cursor:default}

.facts {display:grid;grid-template-columns:repeat(3,minmax(0,1fr));border:1px solid var(--line);border-radius:6px;overflow:hidden}
.stat {padding:9px 11px;border-bottom:1px solid var(--line);min-width:0}
.stat:not(:nth-child(3n)) {border-right:1px solid var(--line)}
.stat:nth-last-child(-n+3) {border-bottom:0}
.stat dd {margin-top:2px;font-size:16px;font-weight:620;overflow-wrap:anywhere}
.note {margin-top:11px;padding-left:10px;border-left:2px solid #425a82;color:var(--muted);font-size:12px}
.ai .panel-head {background:#182742;border-radius:8px 8px 0 0}
.ai-note {color:var(--muted);margin-top:12px;font-size:12px}
.ai-card {margin-top:11px;padding:12px;border:1px solid #34496d;border-radius:6px;background:#132239}
.ai-card h3 {font-size:15px;margin:3px 0 6px}
.ai-card p {overflow-wrap:anywhere}
.ai-detail {margin-top:9px;display:grid;gap:5px;color:var(--muted);font-size:12px}
.ai-detail div {display:grid;grid-template-columns:75px 1fr;gap:7px}
.ai-detail dd {overflow-wrap:anywhere}
.ai-budget {margin-top:11px;border-top:1px solid var(--line);padding-top:9px;color:var(--muted);font-size:12px}
.empty {padding:10px 0;color:var(--muted)}
.activity {margin-top:17px;display:grid;grid-template-columns:1fr 1fr;gap:17px}
.table-wrap {overflow:auto}
table {border-collapse:collapse;width:100%;font-size:13px;white-space:nowrap}
th {text-align:left;color:var(--muted);font-weight:500;background:#142034}
th,td {padding:10px 12px;border-bottom:1px solid var(--line)}
tbody tr:last-child td {border-bottom:0}
td:first-child {font-weight:700;color:var(--accent)}
td.empty-cell {font-weight:400;color:var(--muted);white-space:normal;padding:19px 13px}
.open-orders {margin-top:17px}
.scan .facts {grid-template-columns:1fr 1fr;border:0;border-radius:0}
.scan .stat {border-bottom:0;border-right:1px solid var(--line)}
.scan .stat:nth-child(-n+2) {border-bottom:1px solid var(--line)}
.scan .stat:nth-child(2n) {border-right:0}
footer {margin-top:17px;color:var(--muted);font-size:12px}
@media(max-width:970px) {
  .wrap {width:calc(100% - 38px)}
  .metrics {grid-template-columns:repeat(3,minmax(0,1fr))}
  .kpi:nth-child(4) {border-left:0}
  .kpi:nth-child(n+4) {border-top:1px solid var(--line)}
  nav {gap:15px}
  .top .wrap {gap:23px}
}
@media(max-width:740px) {
  .workspace,.activity {grid-template-columns:minmax(0,1fr)}
  .top .wrap {flex-wrap:wrap;gap:0;min-height:0;padding-top:11px}
  nav {order:2;width:100%;overflow:auto;padding:9px 0;gap:20px}
  .top-right {gap:7px}
  main.wrap {padding-top:20px}
  .heading {align-items:flex-start;flex-direction:column;gap:5px}
  .status-strip {align-items:flex-start;flex-direction:column;gap:4px}
}
@media(max-width:420px) {
  .wrap {width:calc(100% - 24px)}
  .kpi {padding:11px 8px}
  .panel-head,.panel-body {padding-left:11px;padding-right:11px}
  .quote-value {font-size:23px}
  th,td {padding:9px 7px}
  #tradesTitle + .hint {overflow-wrap:anywhere}
  #tradeList td:last-child {white-space:normal;min-width:57px}
  .stat {padding:8px 7px}
}
</style>
</head>
<body>
<header class="top"><div class="wrap">
  <a class="brand" href="/us" aria-label="Paperbot 美股看板首页"><span class="brand-mark" aria-hidden="true">
    <svg width="21" height="21" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><path d="M3 19h18M5 14l4-4 4 2 6-7m-4 0h4v4"/></svg>
  </span>Paperbot</a>
  <nav aria-label="看板导航"><a href="#overview">账户总览</a><a href="#stocks">股票</a><a href="#ai">AI 分析</a><a href="#research">策略验证</a><a href="#activity">交易记录</a><a href="#open-orders">未结订单</a></nav>
  <div class="top-right"><span class="tag" id="dailyEntryLimit">每日入场上限 —</span><span class="tag" id="executionMode">模拟盘</span><button type="button" class="refresh" id="refresh">刷新数据</button></div>
</div></header>
<main class="wrap" id="overview">
  <div class="heading"><div><h1>美股模拟看板</h1><p class="muted">跟踪组合表现、量化信号与 DeepSeek 复核</p></div><span class="hint" id="started">运行起点 —</span></div>
  <div class="status-strip" id="statusStrip" data-health="warning">
    <div class="status-text"><span class="status-dot" aria-hidden="true"></span><strong id="state" role="status">正在读取状态</strong></div>
    <span id="updated" class="hint">每 10 秒更新</span>
  </div>
  <dl class="metrics" aria-label="模拟账户指标">
    <div class="kpi primary"><dt>总资产 · USD</dt><dd id="equity">—</dd></div>
    <div class="kpi"><dt>累计盈亏 · USD</dt><dd id="profit">—</dd></div>
    <div class="kpi"><dt>现金余额 · USD</dt><dd id="cash">—</dd></div>
    <div class="kpi"><dt>累计收益率</dt><dd id="return">—</dd></div>
    <div class="kpi"><dt>当前持仓</dt><dd id="positions">—</dd></div>
    <div class="kpi"><dt>未结订单</dt><dd id="orders">—</dd></div>
  </dl>
  <div class="workspace">
    <section class="panel" id="stocks" aria-labelledby="stocksTitle">
      <div class="panel-head"><div><h2 id="stocksTitle">股票详情</h2><p class="hint">点击股票代码查看行情与指标</p></div><span class="tag">IEX · 15 分钟 K 线</span></div>
      <div class="panel-body">
        <div class="tickers" id="tickerList" aria-label="选择股票"><span class="hint">正在读取股票</span></div>
        <div class="quote"><div><div class="quote-title" id="symbol">—</div><div class="quote-value number" id="lastPrice">—</div></div><div class="quote-meta hint"><div id="priceSource">价格待更新</div><div id="barTime">—</div></div></div>
        <div class="profile" aria-label="标的简介">
          <div class="profile-head"><strong id="companyName">标的简介</strong><span class="hint" id="companyType"></span>
            <a class="profile-source" id="companySource" target="_blank" rel="noopener noreferrer" hidden>资料来源</a>
          </div>
          <p id="companyDescription">选择股票后查看公司或基金简介</p>
        </div>
        <figure class="chart" aria-labelledby="chartTitle">
          <figcaption><strong id="chartTitle">盘中 K 线</strong><span id="chartWindow">已收盘 · 15 分钟</span></figcaption>
          <svg id="chartSvg" viewBox="0 0 640 200" role="img" aria-label="股票价格和成交量图" hidden></svg>
          <div class="chart-bottom"><p id="chartDetail" aria-live="polite">当前快照暂无连续行情</p><div class="chart-controls" id="chartControls" hidden>
            <button id="chartPrev" type="button" aria-label="上一根 K 线">‹</button><button id="chartNext" type="button" aria-label="下一根 K 线">›</button>
          </div></div>
        </figure>
        <dl class="facts">
          <div class="stat"><dt>快线 SMA · USD</dt><dd id="smaFast">—</dd></div><div class="stat"><dt>慢线 SMA · USD</dt><dd id="smaSlow">—</dd></div><div class="stat"><dt>RSI</dt><dd id="rsi">—</dd></div>
          <div class="stat"><dt>动量</dt><dd id="momentum">—</dd></div><div class="stat"><dt>15 分钟波动率</dt><dd id="volatility">—</dd></div><div class="stat"><dt>量比</dt><dd id="volumeRatio">—</dd></div>
        </dl>
        <p class="note" id="quantStatus">等待量化分析记录</p>
      </div>
    </section>
    <div class="analysis-column">
    <section class="panel ai" id="ai" aria-labelledby="aiTitle">
      <div class="panel-head"><div><h2 id="aiTitle">AI 分析</h2><p class="hint">复核依据、数据时间与风控约束</p></div><span class="tag">DeepSeek</span></div>
      <div class="panel-body">
        <p class="hint" id="modelStatus">正在读取模型状态</p>
        <div id="modelList" aria-label="当前股票的模型复核"><p class="empty">等待模型复核记录</p></div>
        <div class="ai-budget" id="modelBudget">调用额度待更新</div>
        <p class="ai-note">模型建议用于分析。实际委托和成交以模拟券商记录为准。</p>
      </div>
    </section>
    <section class="panel scan" aria-labelledby="scanTitle">
      <div class="panel-head"><div><h2 id="scanTitle">行情扫描</h2><p class="hint" id="scanStatus">等待扫描状态</p></div><span class="tag">Alpaca IEX</span></div>
      <dl class="facts"><div class="stat"><dt>股票池</dt><dd id="pool">—</dd></div><div class="stat"><dt>本轮已检查</dt><dd id="checked">—</dd></div><div class="stat"><dt>本轮候选</dt><dd id="candidates">—</dd></div><div class="stat"><dt>扫描时间</dt><dd id="scanTime">—</dd></div></dl>
    </section>
    <section class="panel" id="research" aria-labelledby="researchTitle">
      <div class="panel-head"><div><h2 id="researchTitle">策略验证</h2><p class="hint" id="researchStatus">等待前瞻样本</p></div><span class="tag">研究模式</span></div>
      <div class="panel-body">
        <dl class="facts"><div class="stat"><dt>已结算 cohort</dt><dd id="settledCohorts">—</dd></div><div class="stat"><dt>待结算 cohort</dt><dd id="pendingCohorts">—</dd></div><div class="stat"><dt>状态模型</dt><dd id="regimeStatus">—</dd></div></dl>
        <div class="ai-budget" id="researchPolicies">暂无成本后比较</div>
        <p class="ai-note">参考策略与激进策略只做前瞻研究，不会自动替换正式策略。只有两个成本情景都通过预设标准，才会进入后续影子晋级。</p>
      </div>
    </section>
    </div>
  </div>
  <div class="activity" id="activity">
    <section class="panel" aria-labelledby="holdingsTitle">
      <div class="panel-head"><div><h2 id="holdingsTitle">当前持仓</h2><p class="hint" id="holdingNote">持仓与浮动盈亏 · USD</p></div></div>
      <div class="table-wrap" tabindex="0" aria-label="当前持仓表"><table>
        <thead><tr><th scope="col">股票</th><th scope="col">股数</th><th scope="col">均价</th><th scope="col">参考价</th><th scope="col">市值</th><th scope="col">浮盈亏</th></tr></thead>
        <tbody id="holdingList"><tr><td colspan="6" class="empty-cell">等待账户快照</td></tr></tbody>
      </table></div>
    </section>
    <section class="panel" aria-labelledby="tradesTitle">
      <div class="panel-head"><div><h2 id="tradesTitle">近期模拟成交</h2><p class="hint" id="orderNote">等待委托数据</p></div></div>
      <div class="table-wrap" tabindex="0" aria-label="近期模拟成交表"><table>
        <thead><tr><th scope="col">股票</th><th scope="col">方向</th><th scope="col">股数</th><th scope="col">成交均价</th><th scope="col">状态</th><th scope="col">时间</th></tr></thead>
        <tbody id="tradeList"><tr><td colspan="6" class="empty-cell">等待成交记录</td></tr></tbody>
      </table></div>
    </section>
  </div>
  <section class="panel open-orders" id="open-orders" aria-labelledby="openOrdersTitle">
    <div class="panel-head"><div><h2 id="openOrdersTitle">未结订单</h2><p class="hint" id="openOrdersHint">等待订单快照</p></div><span class="tag">模拟委托</span></div>
    <div class="table-wrap" tabindex="0" aria-label="未结订单表"><table>
      <thead><tr><th scope="col">股票</th><th scope="col">方向 / 类型</th><th scope="col">委托股数</th><th scope="col">已成交</th><th scope="col">限价 / 止损价 · USD</th><th scope="col">有效期</th><th scope="col">状态</th><th scope="col">最近更新</th></tr></thead>
      <tbody id="openOrdersList"><tr><td colspan="8" class="empty-cell">等待核验</td></tr></tbody>
    </table></div>
  </section>
  <footer id="quality">所有时间为北京时间 · 资金来自虚拟账户 · 报价按来源和时间显示</footer>
</main>
<script>
const $ = id => document.getElementById(id);
const finite = value => typeof value === 'number' && Number.isFinite(value);
const decimals = new Intl.NumberFormat('zh-CN', {minimumFractionDigits:2, maximumFractionDigits:2});
const integers = new Intl.NumberFormat('zh-CN');
const shares = new Intl.NumberFormat('zh-CN', {maximumFractionDigits:6});
const quantity = value => finite(value) ? shares.format(value) : '—';
const dateTime = new Intl.DateTimeFormat('zh-CN', {timeZone:'Asia/Shanghai', month:'2-digit', day:'2-digit', hour:'2-digit', minute:'2-digit', hourCycle:'h23'});
const money = value => finite(value) ? decimals.format(value) : '—';
const count = value => Number.isInteger(value) && value >= 0 ? integers.format(value) : '—';
const signed = (value, suffix='') => finite(value) ? (value > 0 ? '+' : '') + money(value) + suffix : '—';
const timestamp = value => finite(value) && value > 0 && value < 8e12 ? dateTime.format(value * 1000) : '—';
const text = (id,value) => { $(id).textContent = value; };
const make = (tag,value,className) => {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (value != null) element.textContent = value;
  return element;
};
const tone = value => value > 0 ? 'positive' : value < 0 ? 'negative' : '';
const list = rows => Array.isArray(rows) ? rows : [];
const companyProfiles = new Map([
  ['TIMB',['巴西 TIM（TIM S.A.）','电信 · 存托股份','巴西电信运营商，为个人和企业提供移动通信、固定宽带及企业通信服务。TIMB 是其在纽交所交易的美国存托股份。','https://www.sec.gov/Archives/edgar/data/1826168/000129281426001915/timbform20f_2025.htm']],
  ['OPCH',['Option Care Health（输注护理）','医疗服务','为美国急性病和慢性病患者提供居家或门诊输注治疗及相关护理服务。','https://investors.optioncarehealth.com/']],
  ['NLY',['安纳利资本管理','抵押贷款类房地产投资信托','投资美国住房抵押贷款相关资产，业务涵盖机构抵押贷款支持证券、住宅信贷和抵押贷款服务权。','https://www.annaly.com/what-we-do']],
  ['NCLH',['挪威邮轮控股','旅游 · 邮轮','经营 Norwegian Cruise Line、Oceania Cruises 和 Regent Seven Seas Cruises 三个邮轮品牌，提供不同类型的邮轮度假航线。','https://www.nclhltd.com/investors/company-information']],
  ['AAPL',['苹果公司','消费电子','设计并销售 iPhone、Mac、iPad 和可穿戴设备，同时提供 App Store、云存储及其他数字服务。','https://www.sec.gov/Archives/edgar/data/320193/000032019326000026/aapl-20260926.htm']],
  ['MSFT',['微软','软件与云服务','提供 Azure 云服务、Microsoft 365 办公软件、Windows 和 Xbox 等产品与服务。','https://www.microsoft.com/investor/reports/ar26/']],
  ['AMD',['超威半导体','半导体','设计用于个人电脑、游戏设备和数据中心的处理器、图形芯片及 AI 加速器。','https://www.sec.gov/Archives/edgar/data/2488/000000248826000018/amd-20251227.htm']],
  ['NVDA',['英伟达','半导体与计算平台','开发 GPU、加速计算软硬件和网络产品，服务于数据中心、AI 和图形应用。','https://www.sec.gov/Archives/edgar/data/1045810/000104581026000021/nvda-20260125.htm']],
  ['SPY',['标普 500 指数 ETF（SPDR）','交易所交易基金','基金力求在扣除费用前跟踪标普 500 指数，覆盖美国大盘股。','https://www.ssga.com/us/en/individual/etfs/state-street-spdr-sp-500-etf-trust-spy']]
]);
function paintCompany(symbol) {
  const profile = companyProfiles.get(symbol);
  text('companyName',profile ? profile[0] : '标的简介');
  text('companyType',profile ? profile[1] : '');
  text('companyDescription',profile ? profile[2] : symbol ? '该标的暂无已核验的中文简介' : '选择股票后查看公司或基金简介');
  const source = $('companySource');
  source.hidden = !profile;
  if (profile) source.setAttribute('href',profile[3]);
  else source.removeAttribute('href');
}
const actionLabels = {buy:'倾向买入',sell:'倾向卖出',hold:'观望'};
const vetoLabels = {strategy_not_accepted:'策略尚待验收',execution_not_enabled:'AI 服务不直接下单',
  model_outside_candidate:'模型建议超出量化候选',model_not_configured:'量化观察独立运行'};
const modelStates = {reviewed:'已生成复核记录',waiting_for_new_bar:'等待新一根有效 K 线',
  market_closed:'休市 · 定期复核暂停',input_unavailable:'行情不足或过期',
  rate_limited:'本时段已达调用上限',budget_exhausted:'今日调用额度已用完',
  model_unavailable:'本轮模型响应未通过核验'};
const quantReasons = {insufficient_bars:'行情样本不足，等待指标预热',input_unavailable:'本轮行情暂不可用',
  invalid_or_stale_bars:'行情缺失或过期',rules_evaluated:'量化规则已评估'};
const regimeStates = {waiting_for_first_cohort:'等待首组到期样本',awaiting_history:'累计历史样本',
  calibrating:'校准波动状态',selecting:'比较策略',selected:'已选择影子策略',
  insufficient_support:'样本覆盖不足',unavailable:'研究快照暂不可用'};
let selected = null;
let latest = {};
let busy = false;
function table(id, rows, empty, columns=6) {
  const target = $(id);
  if (!rows.length) {
    const tr = make('tr');
    const cell = make('td',empty,'empty-cell');
    cell.colSpan = columns;
    tr.append(cell);
    target.replaceChildren(tr);
    return;
  }
  target.replaceChildren(...rows.map(values => {
    const tr = make('tr');
    values.forEach(value => tr.append(Array.isArray(value) ? make('td',value[0],value[1]) : make('td',value)));
    return tr;
  }));
}
function paintStocks(d) {
  const valid = d.details_ok === true;
  const holdings = valid ? list(d.holdings) : [];
  const trades = valid ? list(d.recent_trades) : [];
  table('holdingList',holdings.map(h => [
    h.symbol,quantity(h.quantity),money(h.average_cost_usd),money(h.reference_price_usd),
    money(finite(h.quantity) && finite(h.reference_price_usd) ? h.quantity * h.reference_price_usd : null),[signed(h.unrealized_usd),tone(h.unrealized_usd)]
  ]), valid ? '当前没有模拟持仓' : '持仓暂待核验');
  text('holdingNote',valid && d.holdings_limited ? '仅展示快照提供的前 20 只持仓 · USD' : '成本、参考价与浮动盈亏 · USD');
  table('tradeList',trades.map(t => [
    t.symbol,t.side === 'buy' ? '买入' : '卖出',quantity(t.quantity),money(t.average_price_usd),
    t.status === 'filled' ? '全部成交' : '部分成交',timestamp(t.reported_at) + (t.time_kind === 'filled_at' ? '' : ' 更新')
  ]), valid ? '当前记录范围内暂无模拟成交' : '成交记录暂待核验');
  const brokerOrders = d.broker_open_orders;
  const localOpenCount = valid || d.accounting_ok === true ? d.open_orders_count : null;
  const openCount = brokerOrders ? brokerOrders.count : localOpenCount;
  text('orders',count(openCount));
  text('orderNote',valid ? (d.history_window_limited ? '仅展示最近的成交记录' : '模拟券商成交记录') : '成交记录待核验');
  const pending = brokerOrders ? list(brokerOrders.orders) : valid ? list(d.open_orders) : [];
  const states = {open:'待成交',new:'待成交',accepted:'已受理',pending_new:'待受理',
    accepted_for_bidding:'等待报价',partially_filled:'部分成交',pending_cancel:'撤单处理中',
    pending_replace:'修改处理中',done_for_day:'当日已暂停',suspended:'暂停',calculated:'清算处理中',stopped:'已锁定'};
  const orderTime = brokerOrders ? brokerOrders.observed_at : d.observed_at;
  const orderSource = brokerOrders ? '券商快照' : '本地对账快照';
  const orderDifference = brokerOrders && Number.isInteger(localOpenCount) && localOpenCount!==openCount ?
    ' · 本地对账 ' + count(localOpenCount) + ' 笔' : '';
  text('openOrdersHint',Number.isInteger(openCount) ? count(openCount) + ' 笔未结委托 · ' + orderSource + ' ' + timestamp(orderTime) +
    orderDifference + (pending.length && openCount > pending.length ? ' · 仅展示最近 20 笔' : '') : '订单快照待核验');
  table('openOrdersList',pending.map(o => [o.symbol,
    (o.side === 'buy' ? '买入' : '卖出') + (o.kind === 'stop' ? '止损' : '限价'),
    quantity(o.quantity),quantity(o.filled_quantity),money(o.kind === 'stop' ? o.stop_price_usd : o.limit_price_usd),
    o.time_in_force === 'gtc' ? '撤单前有效' : '当日有效',states[o.status] || '待核验',timestamp(o.updated_at)
  ]),openCount === 0 ? '当前无未结订单' : Number.isInteger(openCount) ? (d.view==='public' ? '挂单明细可在个人看板查看' : '订单数量已知，明细尚待核验') : '未结订单待核验',8);
}
function paintModel(model, symbol) {
  const m = model || {};
  text('modelStatus',modelStates[m.status] || '模型状态待更新');
  text('modelBudget',Number.isInteger(m.attempts_today) ? '今日调用 ' + count(m.attempts_today) + ' / ' + count(m.daily_limit) + ' 次 · ' + timestamp(m.generated_at) : '调用额度待更新');
  const rows = list(m.decisions);
  const row = symbol ? rows.find(r => r.symbol === symbol) : rows[0];
  const target = $('modelList');
  if (!row) {
    target.replaceChildren(make('p',symbol ? symbol + ' 暂无模型复核' : '暂无可展示的模型复核','empty'));
    return;
  }
  const card = make('article',null,'ai-card');
  const detail = make('dl',null,'ai-detail');
  const vetoes = list(row.vetoes).map(v => vetoLabels[v]).filter(Boolean).join('、');
  const context = row.current_at_display === true ? '近期收盘线复核' :
    row.context === 'historical_review' ? '历史复核' : '较早的收盘线复核';
  for (const [key,value] of [
    ['行情时间',timestamp(row.bar_ends_at)],
    ['复核时间',timestamp(row.reviewed_at)],['模型',row.model || '—'],['风控约束',vetoes || '—']
  ]) {
    const item = make('div');
    item.append(make('dt',key),make('dd',value));
    detail.append(item);
  }
  card.append(make('div',context,'hint'),make('h3',row.symbol + ' · ' + (actionLabels[row.action] || '观望')),make('p',row.reason),detail);
  target.replaceChildren(card);
}
function paintResearch(research) {
  const r=research||{};
  const policies=r.policies||{};
  text('researchStatus',r.status==='collecting'?'前瞻样本收集中':r.status==='selected'?'已有影子选型':'研究状态待更新');
  text('settledCohorts',count(r.settled_cohorts));
  text('pendingCohorts',count(r.pending_cohorts));
  text('regimeStatus',regimeStates[r.model_status]||'等待状态评估');
  const summary=name=>{
    const p=policies[name];if(!p)return '—';
    const s=p.scenarios||{};
    return count(p.sampled_entries)+' 次 · 2bps ' + signed(s['2']?.net_pnl_usd) +
      ' USD · 10bps ' + signed(s['10']?.net_pnl_usd) + ' USD';
  };
  text('researchPolicies','参考策略：'+summary('reference')+'；激进策略：'+summary('aggressive'));
}
const chartTime = new Intl.DateTimeFormat('zh-CN', {timeZone:'Asia/Shanghai', hour:'2-digit', minute:'2-digit', hourCycle:'h23'});
let activeBars = [];
let activeChartSymbol = null;
let barIndex = -1;
let chartSource = '';
function svgNode(tag, attrs, label) {
  const node = document.createElementNS('http://www.w3.org/2000/svg',tag);
  for (const [name,value] of Object.entries(attrs)) node.setAttribute(name,String(value));
  if (label != null) node.textContent = label;
  return node;
}
function drawChart() {
  const svg = $('chartSvg');
  const bars = activeBars;
  const visible = bars.length > 0;
  if (visible) svg.removeAttribute('hidden');
  else svg.setAttribute('hidden','');
  $('chartControls').hidden = !visible;
  svg.replaceChildren();
  text('chartWindow',visible ? chartSource + ' · ' + bars.length + ' 根 · 15 分钟' : '已收盘 · 15 分钟');
  if (!visible) {
    text('chartDetail',latest.view==='public' ? '连续 K 线可在个人看板查看' : '当前快照暂无连续行情');
    return;
  }
  const hi = Math.max(...bars.map(bar => bar[2]));
  const lo = Math.min(...bars.map(bar => bar[3]));
  const pad = Math.max((hi-lo)*0.08,hi*0.00025,0.01);
  const volume = Math.max(1,...bars.map(bar => bar[5]));
  const firstEnd = bars[0][0];
  const step = 540/(1+(bars.at(-1)[0]-firstEnd)/900);
  const width = Math.min(16,step*0.62);
  const x = i => 16+((bars[i][0]-firstEnd)/900+0.5)*step;
  const y = value => 10+122*(hi+pad-value)/(hi-lo+2*pad);
  const current = bars[barIndex];
  svg.append(svgNode('rect',{x:x(barIndex)-step/2,y:8,width:step,height:167,class:'selected-bar'}));
  for (const value of new Set([hi,(hi+lo)/2,lo])) {
    const lineY = y(value);
    svg.append(svgNode('line',{x1:16,x2:556,y1:lineY,y2:lineY,class:'axis'}),
      svgNode('text',{x:636,y:lineY+5,'text-anchor':'end'},money(value)));
  }
  svg.append(svgNode('line',{x1:16,x2:556,y1:175,y2:175,class:'axis'}));
  for (const [i,bar] of bars.entries()) {
    const [,open,high,low,close,v] = bar;
    const left = x(i);
    const color = close>=open ? 'candle-up' : 'candle-down';
    const wick = svgNode('line',{x1:left,x2:left,y1:y(high),y2:y(low),class:color});
    const candle = svgNode('rect',{x:left-width/2,y:y(Math.max(open,close)),width,
      height:Math.max(1.4,Math.abs(y(open)-y(close))),class:color});
    const volumeBar = svgNode('rect',{x:left-width/2,y:175-31*v/volume,width,height:31*v/volume,class:color+' volume'});
    const target = svgNode('rect',{x:left-step/2,y:8,width:step,height:167,fill:'transparent'});
    target.addEventListener('click',() => { barIndex=i; drawChart(); });
    svg.append(wick,candle,volumeBar,target);
  }
  svg.append(svgNode('text',{x:16,y:195},chartTime.format(bars[0][0]*1000)),
    svgNode('text',{x:556,y:195,'text-anchor':'end'},chartTime.format(bars[bars.length-1][0]*1000)));
  const [end,open,high,low,close,vol] = current;
  text('chartDetail',timestamp(end) + '  开 ' + money(open) + '  高 ' + money(high) +
    '  低 ' + money(low) + '  收 ' + money(close) + '  量 ' + quantity(vol) + ' 股');
  $('chartPrev').disabled = barIndex===0;
  $('chartNext').disabled = barIndex===bars.length-1;
}
function paintChart(row, history, symbol) {
  const audited = list(row?.bars);
  const bars = audited.length ? audited : list(history?.bars);
  chartSource = audited.length ? '量化输入' : history ? history.session_date + ' 美东 · Alpaca IEX' : '';
  const latestEnd = bars.at(-1)?.[0];
  if (symbol!==activeChartSymbol || latestEnd!==activeBars.at(-1)?.[0]) barIndex=bars.length-1;
  activeChartSymbol = symbol;
  activeBars = bars;
  if (barIndex<0 || barIndex>=bars.length) barIndex=bars.length-1;
  drawChart();
}
for (const [id,direction] of [['chartPrev',-1],['chartNext',1]]) {
  $(id).addEventListener('click',() => {
    barIndex=Math.max(0,Math.min(activeBars.length-1,barIndex+direction));
    drawChart();
  });
}

function paintSymbol(d) {
  const a = d.analysis || {};
  const rows = list(a.decisions);
  const positions = d.details_ok === true ? list(d.holdings) : [];
  const symbols = [...new Set([...positions,...rows,...list(d.model?.decisions)].map(item => item.symbol).filter(Boolean))];
  if (!symbols.includes(selected)) selected = symbols[0] || null;
  const tickerList = $('tickerList');
  if (tickerList.dataset.symbols !== JSON.stringify(symbols)) {
    tickerList.dataset.symbols = JSON.stringify(symbols);
    const buttons = symbols.map(s => {
      const button = make('button',s,'ticker');
      button.type = 'button';
      button.dataset.symbol = s;
      const profile = companyProfiles.get(s);
      if (profile) button.append(make('span',' ' + profile[0],'ticker-name'));
      button.addEventListener('click',() => { selected = s; paintSymbol(latest); });
      return button;
    });
    tickerList.replaceChildren(...(buttons.length ? buttons : [make('span','本轮暂无股票快照','hint')]));
  }
  for (const button of tickerList.children) {
    if (button.tagName === 'BUTTON') button.setAttribute('aria-pressed',String(button.dataset.symbol === selected));
  }
  const row = rows.find(item => item.symbol === selected);
  const holding = positions.find(item => item.symbol === selected);
  const f = row?.features || {};
  const price = finite(f.last_price_usd) ? f.last_price_usd : holding?.reference_price_usd;
  text('symbol',selected || '股票待更新');
  paintCompany(selected);
  text('lastPrice',finite(price) ? '$' + money(price) : '—');
  text('priceSource',finite(f.last_price_usd) ? '已收盘 K 线 · USD' : finite(price) ? '券商持仓参考价 · USD' : '暂无核验价格');
  text('barTime',timestamp(finite(f.last_price_usd) ? row.bar_ends_at : holding ? d.observed_at : null));
  text('smaFast',money(f.sma_fast_usd));
  text('smaSlow',money(f.sma_slow_usd));
  text('rsi',money(f.rsi_sma));
  text('momentum',finite(f.momentum_fraction) ? signed(f.momentum_fraction * 100,'%') : '—');
  text('volatility',finite(f.volatility_15m_fraction) ? money(f.volatility_15m_fraction * 100) + '%' : '—');
  text('volumeRatio',finite(f.volume_ratio) ? money(f.volume_ratio) + '×' : '—');
  const signal = row?.entry_candidate ? '入场候选' : row?.exit_candidate ? '退出候选' : '观望';
  const quant = row ? (quantReasons[row.reason] || '量化状态待核验') + ' · ' + signal + ' · ' + timestamp(row.generated_at) :
    a.status === 'market_closed' ? '美股休市 · 等待下一个交易时段' : '该股票暂无最新量化指标';
  text('quantStatus',quant);
  paintChart(row,d.history_market?.[selected],selected);
  paintModel(d.model,selected);
}
function paint(d) {
  latest = d;
  const checked = d.accounting_ok === true;
  const current = checked && d.account_snapshot_current !== false;
  const usableDetails = d.details_ok === true;
  const scan = d.scan || {};
  text('state',d.system_status || '状态暂时不可用');
  const marketClosed = d.pilot_status === 'market_closed' || /休市/.test(d.system_status || '');
  text('executionMode',d.execution_enabled!==true ? '只读观察' : marketClosed ? '模拟已授权｜休市' : '模拟执行已授权');
  text('dailyEntryLimit',Number.isInteger(d.daily_entry_limit) ? '每日入场上限 ' + count(d.daily_entry_limit) + ' 笔' : '每日入场上限待核验');
  $('statusStrip').dataset.health = current ? 'ok' : 'warning';
  text('updated','账户记录 ' + timestamp(d.account_observed_at || d.observed_at) + ' · 每 10 秒更新');
  text('started','运行起点 ' + timestamp(d.paper_started_at || d.observing_started_at));
  text('equity',money(checked ? d.equity_usd : null));
  text('cash',money(checked ? d.cash_usd : null));
  for (const [id,value,suffix] of [['profit',d.profit_usd,''],['return',d.return_pct,'%']]) {
    text(id,signed(checked ? value : null,suffix));
    $(id).className = checked ? tone(value) : '';
  }
  text('positions',usableDetails || checked ? count(d.positions_count) : '—');
  text('pool',count(scan.pool_size));
  text('checked',count(scan.checked_count));
  text('candidates',count(scan.candidate_count));
  text('scanTime',timestamp(scan.as_of));
  const analysis = list(d.analysis?.decisions);
  const scanDetail = d.analysis?.status === 'analyzing'
    ? '近几批送入量化 ' + analysis.length + ' 只 · 有效指标 ' + analysis.filter(row => row.features).length
      + ' 只 · 入场候选 ' + analysis.filter(row => row.entry_candidate).length + ' 只'
    : '本批行情已记录 · 候选等待进一步评估';
  text('scanStatus',scan.status === 'ok' ? scanDetail :
    scan.status === 'market_closed' ? '美股休市 · 扫描随交易时段恢复' : '行情扫描暂待更新');
  text('quality',(checked ? (d.account_snapshot_current===false ? '最近一次账户快照已对账 · 本轮仍待核验' : '账户已对账') : '资金数字等待对账') + ' · 北京时间 · 虚拟账户');
  paintStocks(d);
  paintSymbol(d);
  paintResearch(d.research);
}
async function refresh() {
  if (busy) return;
  busy = true;
  $('refresh').disabled = true;
  try {
    const response = await fetch('/api/us/status',{cache:'no-store',signal:AbortSignal.timeout(5000)});
    if (!response.ok) throw Error('unavailable');
    const data = await response.json();
    if (!data || data.mode !== 'paper') throw Error('unverified status');
    paint(data);
  } catch {
    paint({system_status:'连接中断 · 等待状态更新'});
    $('statusStrip').dataset.health = 'error';
  } finally {
    busy = false;
    $('refresh').disabled = false;
  }
}
$('refresh').addEventListener('click',refresh);
refresh();
setInterval(refresh,10000);
</script>
</body>
</html>"""


PAGE = r"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AI 模拟盘状态</title><style>
:root{color-scheme:dark;--bg:#0b0d10;--card:#15191e;--line:#262c33;--text:#f5f7f8;--muted:#9199a4;--green:#56d69a;--red:#ff7777;--gold:#e6bd68}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font-family:Inter,"Segoe UI","Microsoft YaHei",sans-serif}.wrap{width:min(1040px,calc(100% - 32px));margin:0 auto;padding:46px 0 64px}
header{display:flex;align-items:flex-start;justify-content:space-between;gap:24px;margin-bottom:30px}.eyebrow{font-size:12px;letter-spacing:.16em;color:var(--gold);text-transform:uppercase}.title{font-size:clamp(28px,5vw,48px);font-weight:650;letter-spacing:-.04em;margin:7px 0 5px}.sub{color:var(--muted);font-size:14px}.live{display:flex;align-items:center;gap:8px;font-size:13px;color:var(--muted);white-space:nowrap;margin-top:9px}.dot{width:9px;height:9px;border-radius:50%;background:var(--green);box-shadow:0 0 0 5px #56d69a18}.dot.bad{background:var(--red);box-shadow:0 0 0 5px #ff777718}
.grid{display:grid;grid-template-columns:repeat(12,1fr);gap:14px}.card{background:var(--card);border:1px solid var(--line);border-radius:18px;padding:22px}.metric{grid-column:span 3}.wide{grid-column:span 8}.side{grid-column:span 4}.label{color:var(--muted);font-size:13px;margin-bottom:13px}.value{font-size:30px;font-weight:650;letter-spacing:-.035em}.unit{font-size:15px;color:var(--muted);margin-left:5px}.positive{color:var(--green)}.negative{color:var(--red)}.neutral{color:var(--text)}
.row{display:flex;justify-content:space-between;gap:18px;padding:12px 0;border-top:1px solid var(--line);font-size:14px}.row:first-of-type{border-top:0}.muted{color:var(--muted)}.signal{font-size:20px;font-weight:600;margin:3px 0 10px}.reason{color:#c2c8cf;line-height:1.75;font-size:14px;min-height:49px}.pill{display:inline-flex;padding:6px 10px;border:1px solid var(--line);border-radius:999px;font-size:12px;color:var(--muted);margin-top:16px}.progress{height:7px;background:#252a31;border-radius:99px;overflow:hidden;margin:18px 0 10px}.bar{height:100%;width:0;background:var(--gold);border-radius:inherit;transition:width .5s}.foot{margin-top:18px;text-align:right;color:#656d77;font-size:12px}
@media(max-width:760px){.wrap{padding-top:28px}.metric{grid-column:span 6}.wide,.side{grid-column:1/-1}header{display:block}.live{margin-top:18px}}@media(max-width:430px){.metric{grid-column:1/-1}.grid{gap:10px}.card{padding:19px}}
</style></head><body><main class="wrap"><header><div><div class="eyebrow">DeepSeek × Freqtrade</div><h1 class="title">100 USDT 模拟盘</h1><div class="sub">30 天实验 · BTC/USDT 现货 · 只读状态</div></div><div class="live"><span id="dot" class="dot"></span><span id="status">正在读取</span></div></header>
<section class="grid"><article class="card metric"><div class="label">当前总资产</div><div class="value"><span id="equity">—</span><span class="unit">USDT</span></div></article><article class="card metric"><div class="label">累计盈亏</div><div id="profit" class="value">—</div></article><article class="card metric"><div class="label">累计收益率</div><div id="return" class="value">—</div></article><article class="card metric"><div class="label">当前持仓</div><div class="value"><span id="openCount">—</span><span class="unit">笔</span></div></article>
<article class="card wide"><div class="label">最新 AI 判断</div><div id="signal" class="signal">—</div><div id="reason" class="reason">—</div><div id="confidence" class="pill">模型自评分 —</div></article><article class="card side"><div class="label">交易表现</div><div class="row"><span class="muted">已完成交易</span><strong id="closed">—</strong></div><div class="row"><span class="muted">胜率</span><strong id="winRate">—</strong></div><div class="row"><span class="muted">已实现盈亏</span><strong id="realized">—</strong></div><div class="row"><span class="muted">浮动盈亏</span><strong id="unrealized">—</strong></div><div class="row"><span class="muted">参数验证</span><strong id="optimizer">—</strong></div></article>
<article class="card wide"><div class="label">当前仓位</div><div id="position"><div class="muted">暂无持仓，等待符合条件的模拟信号。</div></div></article><article class="card side"><div class="label">实验进度</div><div class="progress"><div id="bar" class="bar"></div></div><div class="row"><span class="muted">开始</span><span id="started">—</span></div><div class="row"><span class="muted">结束</span><span id="ends">—</span></div></article></section><div id="updated" class="foot">—</div></main>
<script>
const $=id=>document.getElementById(id), money=n=>n==null?'—':Number(n).toFixed(2), pct=n=>n==null?'—':(n>=0?'+':'')+Number(n).toFixed(2)+'%', tone=(el,n)=>{el.className='value '+(n>0?'positive':n<0?'negative':'neutral')}, dt=v=>v?new Date(v).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}):'—';
function paintPilot(d){if(d.phase!=='experimental_pilot')return;$('started').textContent=date(d.paper_started_at);$('activity').textContent=d.system_status||'试运行状态待更新';$('quality').textContent=d.accounting_ok?'纯模拟试运行。上方为最近一次已对账的资金和持仓；策略绩效尚未通过正式验收。':'试运行中的账户或订单待对账，暂不显示盈亏。';$('updated').textContent='最近执行检查：'+date(d.observed_at)+' · 网页每 10 秒刷新';}
async function refresh(){try{const r=await fetch('/api/status',{cache:'no-store'});const d=await r.json();$('status').textContent=d.system_status;$('dot').className='dot'+(d.bot_running&&d.accounting_ok&&d.valuation_ok?'':' bad');$('equity').textContent=money(d.equity);$('profit').textContent=d.profit_abs==null?'—':(d.profit_abs>=0?'+':'')+money(d.profit_abs)+' USDT';tone($('profit'),d.profit_abs);$('return').textContent=pct(d.return_pct);tone($('return'),d.return_pct);$('openCount').textContent=d.open_count??'—';const map={buy:'建议买入',hold:'继续观望',sell:'建议卖出'};$('signal').textContent=map[d.signal.action]||'继续观望';$('reason').textContent=d.signal.reason;$('confidence').textContent='模型自评分（非盈利概率） '+Math.round(Number(d.signal.confidence)*100)+'% · '+dt(d.signal.generated_at);$('closed').textContent=d.closed_count==null?'—':d.closed_count+' 笔';$('winRate').textContent=d.win_rate==null?'—':Number(d.win_rate).toFixed(1)+'%';$('realized').textContent=d.realized_profit==null?'—':(d.realized_profit>=0?'+':'')+money(d.realized_profit)+' U';$('unrealized').textContent=d.unrealized_profit==null?'—':(d.unrealized_profit>=0?'+':'')+money(d.unrealized_profit)+' U';const o=d.optimizer;$('optimizer').textContent=o.sample_size<o.minimum_samples?'收集中 '+o.sample_size+'/'+o.minimum_samples:'提案待验证 · '+o.sample_size+' 笔样本';$('optimizer').title=o.reason;$('position').innerHTML='';if(!d.positions.length){const x=document.createElement('div');x.className='muted';x.textContent=d.accounting_ok?'暂无持仓，等待符合条件的模拟信号。':'成交数据不可用，持仓待核验。';$('position').appendChild(x)}else d.positions.forEach(p=>{const x=document.createElement('div');x.className='row';const name=document.createElement('span');name.textContent=p.pair+' · '+money(p.stake)+' USDT';const amount=document.createElement('strong');amount.className=p.profit==null?'neutral':p.profit>=0?'positive':'negative';amount.textContent=p.profit==null?'—':(p.profit>=0?'+':'')+money(p.profit)+' U';x.append(name,amount);$('position').appendChild(x)});$('started').textContent=dt(d.started_at);$('ends').textContent=dt(d.ends_at);const a=new Date(d.started_at),b=new Date(d.ends_at),n=new Date();$('bar').style.width=Math.max(0,Math.min(100,(n-a)/(b-a)*100))+'%';$('updated').textContent='自动刷新 · '+new Date(d.updated_at*1000).toLocaleTimeString('zh-CN')}catch(e){$('status').textContent='状态页暂时无法更新';$('dot').className='dot bad'}}refresh();setInterval(refresh,10000);
</script></body></html>"""


def public_us_status(snapshot: dict[str, Any]) -> dict[str, Any]:
    scan = snapshot.get('scan') or {}
    details_ok = snapshot.get('details_ok') is True
    holdings = snapshot.get('holdings') if details_ok and isinstance(snapshot.get('holdings'), list) else []
    trades = snapshot.get('recent_trades') if details_ok and isinstance(snapshot.get('recent_trades'), list) else []
    return dict(
        view='public', mode='paper', phase=snapshot.get('phase'), paper_only=True,
        system_status=snapshot.get('system_status'),
        execution_enabled=snapshot.get('execution_enabled') is True,
        formal_strategy_accepted=False, capital_usd=10000,
        accounting_ok=snapshot.get('accounting_ok') is True,
        account_snapshot_current=snapshot.get('account_snapshot_current') is True,
        account_observed_at=snapshot.get('account_observed_at'),
        daily_entry_limit=snapshot.get('daily_entry_limit'),
        equity_usd=snapshot.get('equity_usd'), cash_usd=snapshot.get('cash_usd'),
        profit_usd=snapshot.get('profit_usd'), return_pct=snapshot.get('return_pct'),
        positions_count=snapshot.get('positions_count'),
        open_orders_count=snapshot.get('open_orders_count'),
        open_orders=(snapshot.get('open_orders')
            if isinstance(snapshot.get('open_orders'),list) else None),
        observed_at=snapshot.get('observed_at'),
        observing_started_at=snapshot.get('observing_started_at'),
        paper_started_at=snapshot.get('paper_started_at'),
        details_ok=details_ok, holdings=holdings, recent_trades=trades,
        holdings_limited=snapshot.get('holdings_limited') is True,
        history_window_limited=snapshot.get('history_window_limited') is True,
        analysis=snapshot.get('analysis'), model=snapshot.get('model'), research=snapshot.get('research'),
        scan={name: scan.get(name) for name in ('status','pool_size','checked_count','candidate_count','as_of')})


PUBLIC_US_PAGE = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Paperbot 美股模拟状态</title>
<style>
  :root{color-scheme:dark;background:#101923;color:#f0f5fb;font:16px system-ui,"Microsoft YaHei",sans-serif}
  body{margin:0}main{max-width:680px;margin:clamp(32px,10vh,100px) auto;padding:0 24px 48px}
  header{border-bottom:1px solid #344556;padding-bottom:20px}
  h1{font-size:clamp(1.6rem,5vw,2.25rem);margin:0;letter-spacing:-.03em}
  p{margin:9px 0 0;color:#aebdcb}#status{color:#d8ebfa;min-height:1.5em}
  dl{margin:0}.pnl{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px 24px;padding:24px 0;border-bottom:1px solid #344556}
  dt{color:#aebdcb;font-size:.9rem}dd{margin:6px 0 0;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}
  .pnl dd{font-size:clamp(1.3rem,5.8vw,2.3rem);font-weight:650}
  .positive{color:#78ddba}.negative{color:#ff9b9b}
  .scan{display:grid;grid-template-columns:repeat(auto-fit,minmax(110px,1fr));gap:18px;padding:22px 0}
  footer{border-top:1px solid #344556;padding-top:14px;font-size:.88rem;color:#aebdcb}
</style></head><body><main>
  <header><h1>Paperbot 美股模拟状态</h1><p id="status" role="status">正在读取运行状态</p></header>
  <dl class="pnl"><div><dt>模拟盈亏（USD）</dt><dd id="profit">—</dd></div><div><dt>模拟收益率</dt><dd id="return">—</dd></div></dl>
  <dl class="scan"><div><dt>扫描股票池</dt><dd id="pool">—</dd></div><div><dt>本批已检查</dt><dd id="checked">—</dd></div><div><dt>本批候选</dt><dd id="candidates">—</dd></div></dl>
  <footer id="updated">账户快照待更新</footer>
</main><script>
  const currency=new Intl.NumberFormat('zh-CN',{minimumFractionDigits:2,maximumFractionDigits:2,signDisplay:'exceptZero'});
  const integer=new Intl.NumberFormat('zh-CN');
  const clock=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',dateStyle:'medium',timeStyle:'medium'});
  const field=id=>document.getElementById(id);
  function paint(data){
    field('status').textContent=data.system_status||'运行状态暂时不可用';
    for(const [id,value,suffix] of [['profit',data.profit_usd,''],['return',data.return_pct,'%']]){
      const available=data.accounting_ok===true&&Number.isFinite(value);
      field(id).textContent=available?currency.format(value)+suffix:'—';
      field(id).className=available?(value>0?'positive':value<0?'negative':''):'';
    }
    const scan=data.scan||{};
    for(const [id,value] of [['pool',scan.pool_size],['checked',scan.checked_count],['candidates',scan.candidate_count]]){
      field(id).textContent=Number.isInteger(value)?integer.format(value):'—';
    }
    field('updated').textContent=Number.isFinite(data.observed_at)?'账户快照 '+clock.format(data.observed_at*1000)+' · 北京时间':'账户快照待更新';
  }
  async function refresh(){
    try{
      const result=await fetch('/api/us/status',{cache:'no-store',signal:AbortSignal.timeout(5000)});
      if(!result.ok) throw new Error('status unavailable');
      paint(await result.json());
    }catch{paint({});}
  }
  refresh();setInterval(refresh,10000);
</script></body></html>"""


class Handler(BaseHTTPRequestHandler):
    market_path = None

    def _send(self, status: int, content_type: str, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path in ('/us','/us/'):
            self._send(200,"text/html; charset=utf-8",US_PAGE.encode('utf-8'))
        elif self.path=='/api/us/status':
            value=read_us_snapshot(market_path=self.market_path)
            now=time.time()
            broker=_read_broker_open_orders(US_PUBLIC_ORDERS_PATH,now=now)
            if broker is not None:
                value['open_orders_count']=broker['count']
                value['open_orders']=broker['orders']
            personal_broker=None
            if self.market_path is not None:
                personal_broker=_read_broker_open_orders(US_BROKER_ORDERS_PATH,now=now)
            if self.market_path is None:
                value=public_us_status(value)
                value['broker_open_orders']=broker
            else:
                value['view']='personal'
                value['broker_open_orders']=personal_broker
                value['history_market']=_read_history_market(US_HISTORY_MARKET_PATH,now=now)
            body=json.dumps(value,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode('utf-8')
            self._send(200,"application/json; charset=utf-8",body)
        elif self.path == "/" or self.path.startswith("/?"):
            self._send(200, "text/html; charset=utf-8", PAGE.encode("utf-8"))
        elif self.path == "/api/status":
            try:
                body = json.dumps(read_snapshot(), ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
            except (ValueError, TypeError, OverflowError):
                self._send(503, "application/json; charset=utf-8", b'{"accounting_ok":false,"valuation_ok":false,"system_status":"unavailable"}')
            else:
                self._send(200, "application/json; charset=utf-8", body)
        elif self.path == "/health":
            self._send(200, "text/plain; charset=utf-8", b"ok\n")
        else:
            self._send(404, "text/plain; charset=utf-8", b"not found\n")

    def log_message(self, fmt: str, *args: Any) -> None:
        return


class PersonalHandler(Handler):
    """Use only a loopback listener reached from the operator's SSH tunnel."""
    market_path = US_MARKET_PATH

    def do_GET(self) -> None:
        hosts=self.headers.get_all('Host',[])
        if (self.server.server_address[0]!='127.0.0.1' or self.client_address[0]!='127.0.0.1'
                or len(hosts)!=1 or not re.fullmatch(r'(localhost|127\.0\.0\.1)(:[0-9]{1,5})?',hosts[0],re.I)):
            self._send(403,"text/plain; charset=utf-8",b"local personal view required\n")
        elif self.path in ('/','/us','/us/','/api/us/status','/health'):
            if self.path=='/':
                self.path='/us'
            super().do_GET()
        else:
            self._send(404,"text/plain; charset=utf-8",b"not found\n")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--personal", action="store_true", help="serve personal details on IPv4 loopback only")
    args = parser.parse_args()
    if args.personal and args.host != "127.0.0.1":
        parser.error("--personal requires --host 127.0.0.1")
    handler = PersonalHandler if args.personal else Handler
    server = ThreadingHTTPServer((args.host, args.port), handler)
    server.serve_forever()


if __name__ == "__main__":
    main()
