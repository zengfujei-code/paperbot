"""Explicit experimental paper pilot; never a claim of strategy acceptance.

The administrator pins this release and a 30-day paper-only authorization. The
coordinator retains independent accounting, risk, controls and original decision
replay. It never uses a model's confidence as a probability or bypasses a veto.
"""
from datetime import datetime,timedelta,timezone
from decimal import Decimal,ROUND_DOWN,localcontext
import hashlib
from pathlib import Path
from zoneinfo import ZoneInfo

from .accountbook import AccountBook
from .broker import PaperBroker
from .controls import ControlJournal
from .data import utc_time
from .decision_journal import (DecisionJournal,capture_decision,capture_close_decision,strategy_digest)
from .execution_policy import PolicySnapshot
from .monitor import ObservationArchive,_publish
from .native_admission import NativeEntrySources,admit_entry
from .native_cleanup import project_groups
from .native_close import prepare_close,NativeCloseGateway
from .native_execution import NativePaperGateway
from .native_recovery import NativeEntryRecovery
from .native_risk_view import prepare_native_risk_view
from .orders import ACTIVE,OrderLedger,_hash,_json,_base,_ts
from .replay_bridge import regular_bytes,strict_json
from .review_queue import (ArchivePosition,ReviewBatch,ReviewCursorStore,ReviewQueueError,
    ReviewCursor,ReviewCursorState,ReviewReference,model_review_head,
    pending_model_reviews,pending_model_reviews_after_cursor)
from .risk import Quote,RiskLimits,RiskState,OrderIntent,_identity
from .runner import _exclusive


class PilotError(RuntimeError):pass


REVIEW_BATCH_LIMIT=8
OPEN_REVIEW_BATCH_LIMIT=4
REVIEW_FAILURE_STATUSES=frozenset(('review_cursor_uninitialized','review_cursor_unavailable',
    'review_queue_unavailable','review_replay_unavailable'))


def account_loss_trigger(*,day_start_equity_usd,high_water_equity_usd,equity,limits):
    """Either account-level loss limit independently requires risk reduction."""
    return (day_start_equity_usd-equity>=limits.max_daily_loss_usd
        or high_water_equity_usd-equity>=limits.max_drawdown_usd)


def recent_same_symbol_entry(records,*,symbol,now):
    """Return whether an owned native entry for this symbol is still cooling down."""
    now=utc_time(now)
    return any(record.get('native_entry') is not None
        and record['intent']['symbol']==symbol
        and timedelta(0)<=now-utc_time(record['created_at'])<timedelta(minutes=120)
        for record in records)


def pending_order_projection(records):
    """Expose current non-terminal orders without account or broker identifiers."""
    from .native_reconciler import _expected
    terminal={'filled','canceled','expired','rejected','held'}
    active=[order for order in _expected(records).values() if order['status'] not in terminal]
    return [dict(symbol=order['symbol'],side=order['side'],kind=order['kind'],
        quantity=order['quantity'],filled_quantity=order['filled_quantity'],status=order['status'],
        time_in_force=order['tif'],limit_price_usd=float(order['limit']) if order['limit'] is not None else None,
        stop_price_usd=float(order['stop']) if order['stop'] is not None else None,
        updated_at=order['updated'].timestamp())
        for order in sorted(active,key=lambda value:value['updated'],reverse=True)[:20]]


class PilotAuthorization:
    def __init__(self,path,expected_sha256):
        self.path=Path(path).absolute();_identity(expected_sha256);self.digest=expected_sha256

    def verify(self,*,policy,limits,now,allow_expired=False):
        try:
            raw=regular_bytes(self.path,8192);value=strict_json(raw);now=utc_time(now)
            if hashlib.sha256(raw).hexdigest()!=self.digest:raise ValueError('authorization changed')
            if (set(value)!={'schema','kind','mode','capital_usd','approved_at','expires_at',
                    'strategy_sha256','risk_limits_sha256','formal_strategy_accepted','live_authorized'}
                    or type(value['schema']) is not int or value['schema']!=1
                    or value['kind']!='experimental_paper_pilot' or value['mode']!='paper'
                    or type(value['capital_usd']) is not int or value['capital_usd']!=10000
                    or value['formal_strategy_accepted'] is not False or value['live_authorized'] is not False
                    or type(policy) is not PolicySnapshot or type(limits) is not RiskLimits
                    or not policy.policy.execution_enabled or policy.policy.acceptance_sha256!=self.digest
                    or value['strategy_sha256']!=policy.policy.strategy_sha256
                    or value['risk_limits_sha256']!=policy.policy.risk_limits_sha256
                    or value['risk_limits_sha256']!=_hash(_json(_base(limits,RiskLimits)))):
                raise ValueError('paper pilot contract')
            start,end=utc_time(value['approved_at']),utc_time(value['expires_at'])
            if not start<=now or not timedelta(0)<end-start<=timedelta(days=30) or not allow_expired and now>=end:
                raise ValueError('paper pilot window')
            return value
        except Exception:raise PilotError('paper_pilot_authorization_unavailable') from None


def repair_status(result):
    if result.status=='submitted' and result.request_sent:return 'protection_repair_dispatched'
    if result.status=='not_sent' and not result.request_sent:return 'protection_repair_not_sent'
    return 'protection_repair_unknown'


def retire_unsent_entry(ledger,identity,*,now):
    """Retain history and release only an expired, never-dispatched entry."""
    now=utc_time(now)
    with ledger._db(True) as db:
        ledger._verify(db);row=ledger._load(db,identity)
        if (row.get('native_entry') is None or row['state']!='reserved'
                or row['submission_claimed_at'] is not None or row['broker_order_id'] is not None
                or row['filled_quantity']!=0 or now<utc_time(row['intent']['expires_at'])):return None
        if now<utc_time(row['updated_at']):raise PilotError('pilot_clock_regression')
        row['risk'].update(allowed=False,violations=list(dict.fromkeys(
            (*row['risk']['violations'],'native_entry_expired_unsubmitted'))))
        row.update(state='expired',updated_at=_ts(now))
        return ledger._persist(db,row,'native_entry_retired',now)


class PilotCoordinator:
    def __init__(self,*,broker,ledger,book,baselines,controls,decisions,repair_decisions,
                 reconciler,policy,authorization,continuity,sources,calendar,limits,snapshots,
                 review_cursor,quote_reader=None,clock=None):
        for value,exact in ((broker,PaperBroker),(ledger,OrderLedger),(book,AccountBook),
                (controls,ControlJournal),(decisions,DecisionJournal),(authorization,PilotAuthorization)):
            if type(value) is not exact:raise PilotError('exact_pilot_dependencies_required')
        self.broker,self.ledger,self.book,self.baselines=broker,ledger,book,baselines
        self.controls,self.decisions,self.repair_decisions=controls,decisions,repair_decisions
        self.reconciler,self.policy,self.authorization=reconciler,policy,authorization
        self.continuity,self.sources,self.calendar,self.limits=continuity,sources,calendar,limits
        self.snapshots=snapshots;self.review_cursor=review_cursor;self.quote_reader=quote_reader
        self.clock=clock or (lambda:datetime.now(timezone.utc))
        self.lock_path=ledger.path.with_name('execution-global')
        self.result=None
        self.account_received_at = None
        self.review_observation=None
        self.review_backlog=False

    def now(self):return utc_time(self.clock())

    def _account_projection(self, book, now):
        from .native_reconciler import _expected
        r=book.receipt.result;a=book.account
        costs={p.symbol:p.average_cost_usd for p in r.inventory}
        records=self.ledger.all_orders();orders=_expected(records)
        open_orders=pending_order_projection(records);open_count=len(open_orders)
        trades=[]
        for o in orders.values():
            if o['filled_quantity']:
                trades.append(dict(symbol=o['symbol'],side=o['side'],quantity=o['filled_quantity'],
                    average_price_usd=float(o['notional']/o['filled_quantity']),reported_at=o['updated'].timestamp(),
                    status='filled' if o['filled_quantity']==o['quantity'] else 'partially_filled',
                    time_kind='updated_at'))
        # Protective stops are OTO child orders. Their fills must remain visible
        # as the corresponding sell, not only as a vanished position.
        for record in records:
            stop=(record.get('native_stop') or {}).get('stop')
            if stop is None or not stop.get('filled_quantity'):continue
            trades.append(dict(symbol=record['intent']['symbol'],side='sell',quantity=stop['filled_quantity'],
                average_price_usd=float(stop['average_fill_price_usd']),
                reported_at=utc_time(stop['updated_at']).timestamp(),
                status='filled' if stop['filled_quantity']==stop['quantity'] else 'partially_filled',
                time_kind='updated_at'))
        return dict(account_observed_at=book.receipt.as_of.timestamp(),cash_usd=float(a.cash_usd),equity_usd=float(a.equity_usd),
            profit_usd=float(r.profit_usd),return_pct=float(r.profit_usd)/100,
            positions_count=len(a.positions),open_orders_count=open_count,
            reconciliation_status='reconciled',reconciliation_findings=[],
            holdings=[dict(symbol=p.symbol,quantity=p.quantity,average_cost_usd=float(costs[p.symbol]),
                reference_price_usd=float(p.reference_price_usd),unrealized_usd=float(
                p.market_value_usd-costs[p.symbol]*p.quantity)) for p in a.positions][:20],
            open_orders=open_orders,
            recent_trades=sorted(trades,key=lambda t:t['reported_at'],reverse=True)[:20])

    def _latest_reconciled_account(self, now, max_age=600):
        count=self.book.verify()['snapshots']
        for sequence in range(count,max(0,count-50),-1):
            book=self.book.snapshot(sequence)
            if (book.receipt.result.reconciled
                    and 0<=(now-book.receipt.as_of).total_seconds()<=max_age):
                return book
        return None

    def _report(self,status,*,symbol=None,action='wait',reasons=(),cycle=None):
        self.account_received_at = None
        now=self.now();report=dict(schema=1,mode='paper',phase='experimental_pilot',capital_usd=10000,
            generated_at=now.timestamp(),status=status,action=action,symbol=symbol,reasons=list(reasons),
            execution_enabled=True,formal_strategy_accepted=False,live_authorized=False,
            accounting_ok=False,cash_usd=None,equity_usd=None,profit_usd=None,return_pct=None,
            positions_count=None,open_orders_count=None,holdings=[],recent_trades=[],open_orders=[],
            entries_paused=None,orders_halted=None,started_at=None,
            max_daily_entries=self.policy.policy.max_daily_entries)
        try:
            records=self.ledger.all_orders()
            day=now.astimezone(ZoneInfo('America/New_York')).date()
            report['open_orders']=pending_order_projection(records)
            report['entries_used_today']=sum(record.get('native_entry') is not None
                and utc_time(record['created_at']).astimezone(ZoneInfo('America/New_York')).date()==day
                for record in records)
            c=self.controls.read(now=now);report.update(entries_paused=c.pause_entries,orders_halted=c.halt_orders)
            approval=self.authorization.verify(policy=self.policy,limits=self.limits,now=now,allow_expired=True)
            report['started_at']=utc_time(approval['approved_at']).timestamp()
            authorized=now<utc_time(approval['expires_at']) and not c.halt_orders and status not in (
                'continuity_unavailable','authorization_unavailable','cycle_unavailable','strategy_changed',
                *REVIEW_FAILURE_STATUSES)
            # This public field means the current cycle may enter new orders.
            # An expired authorization remains referenced only for managing
            # existing exits; it never enables a new entry.
            report['execution_enabled']=authorized and status not in (
                'market_closed','waiting_for_model','observing_signal','daily_entry_limit',
                'reconciliation_pending','inputs_unavailable','trial_complete','orders_halted',
                'entry_not_sent','risk_veto','signal_already_processed','whole_share_budget',
                'symbol_cooldown')
            report['execution_authorized']=authorized
            if cycle is not None:
                book=self.book.snapshot()
                if (book.receipt==cycle.book_receipt and book.receipt.result.reconciled
                        and cycle.orders_sha256==_hash(_json(self.ledger.all_orders()))
                        and 0<=(now-book.receipt.as_of).total_seconds()<=60):
                    self.account_received_at = book.account.received_at
                    report.update(accounting_ok=True,**self._account_projection(book,now))
                    report['account_snapshot_current']=True
                    report.update(reconciliation_status=cycle.status,
                        reconciliation_findings=list(cycle.findings),
                        native_group_states=list(cycle.native_states))
            if not report['accounting_ok']:
                try:
                    book=self._latest_reconciled_account(now)
                    if book is not None:
                        report['last_verified_account']=self._account_projection(book,now)
                        report['account_snapshot_current']=False
                except Exception:
                    pass
        except Exception:report['execution_enabled']=False
        self.result=report
        self._refresh_review_report()
        return report

    def _review_cursor(self,*,opening):
        try:
            head=model_review_head(self.sources.model_archive)
            if type(self.review_cursor) is ReviewCursorStore:
                if not self.review_cursor.path.exists() and not self.review_cursor.path.is_symlink():
                    if opening:
                        raise PilotError('review_cursor_uninitialized')
                    state=self.review_cursor.initialize(head)
                    return ReviewCursor(state.cursor_sequence,state.observed_head,state.updated_at)
                if self.review_cursor.path.is_symlink():
                    raise PilotError('review_cursor_unavailable')
                try:
                    state=self.review_cursor.state()
                    state.verify_head(head)
                    return ReviewCursor(state.cursor_sequence,state.observed_head,state.updated_at)
                except ReviewQueueError:
                    raise PilotError('review_cursor_unavailable') from None
            # Existing callers may pass an already pinned cursor. It is immutable
            # for the current coordinator and cannot silently initialize history.
            if (type(self.review_cursor) not in (ReviewCursor,ReviewCursorState)
                    or self.review_cursor.observed_head.sequence>head.sequence
                    or (self.review_cursor.observed_head.sequence==head.sequence
                        and self.review_cursor.observed_head.digest!=head.digest)):
                raise PilotError('review_cursor_unavailable')
            return self.review_cursor
        except PilotError:
            raise
        except ReviewQueueError:
            raise PilotError('review_queue_unavailable') from None
        except Exception:
            raise PilotError('review_cursor_unavailable') from None

    def _review_state(self,*,opening):
        try:
            head=model_review_head(self.sources.model_archive)
            if type(self.review_cursor) is ReviewCursorStore:
                if not self.review_cursor.path.exists() and not self.review_cursor.path.is_symlink():
                    if opening:
                        raise PilotError('review_cursor_uninitialized')
                    return self.review_cursor.initialize(head)
                if self.review_cursor.path.is_symlink():
                    raise PilotError('review_cursor_unavailable')
                try:
                    state=self.review_cursor.state()
                    state.verify_head(head)
                    return state
                except ReviewQueueError:
                    raise PilotError('review_cursor_unavailable') from None
            if type(self.review_cursor) is ReviewCursorState:
                self.review_cursor.verify_head(head)
                return self.review_cursor
            if type(self.review_cursor) is not ReviewCursor:
                raise PilotError('review_cursor_unavailable')
            self.review_cursor.verify_head(head)
            return ReviewCursorState(self.review_cursor.cursor_sequence,
                self.review_cursor.observed_head,self.review_cursor.updated_at,())
        except PilotError:
            raise
        except ReviewQueueError:
            raise PilotError('review_queue_unavailable') from None
        except Exception:
            raise PilotError('review_cursor_unavailable') from None

    def _verified_review(self,reference,head):
        if type(reference) is not ReviewReference or type(head) is not ArchivePosition:
            raise PilotError('review_queue_contract')
        try:
            # A synthetic fixture may contain several valid review identities for
            # one source bar. The pinned verifier selects by identity and still
            # rechecks every archive record and the current model head.
            evidence=self.sources.review(self.sources.model_archive,reference.identity,
                source_archive=self.sources.quant_archive,expected_model_head=head.witness())
            proof=evidence.read()
            quant=proof['quant']['record'];model=proof['model']['record']
            if (proof['model']['sequence']!=reference.sequence
                    or quant['symbol']!=reference.symbol
                    or model['receipt']['action']!=reference.action):
                raise ValueError('review queue binding mismatch')
            return evidence
        except Exception:
            raise PilotError('review_replay_unavailable') from None

    def _review_priority(self,reviews):
        if type(reviews) is not tuple or any(type(item) is not ReviewReference for item in reviews):
            raise PilotError('review_queue_contract')
        held={p.symbol for p in self.book.snapshot().account.positions}
        priority=[]
        for review in reviews:
            if review.symbol in held and review.action=='sell' and review.exit_candidate:rank=0
            elif review.action=='buy' and review.entry_candidate:rank=1
            else:rank=2
            priority.append((rank,review.sequence,review))
        return min(priority,key=lambda item:(item[0],item[1]))[2]

    def _next_review(self,*,opening,cycle):
        try:
            state=self._review_state(opening=opening)
            if type(self.review_cursor) is ReviewCursorStore:
                batch=pending_model_reviews_after_cursor(self.sources.model_archive,
                    cursor=self.review_cursor,limit=REVIEW_BATCH_LIMIT)
            elif type(self.review_cursor) is ReviewCursorState:
                partial=pending_model_reviews(self.sources.model_archive,
                    after_sequence=state.cursor_sequence,limit=REVIEW_BATCH_LIMIT)
                pending=tuple(review for review in partial.reviews
                    if not state.is_consumed(review))
                batch=ReviewBatch(state.cursor_sequence,partial.head,pending)
            else:
                reviews=[]
                after=state.cursor_sequence
                while len(reviews)<REVIEW_BATCH_LIMIT:
                    partial=pending_model_reviews(self.sources.model_archive,
                        after_sequence=after,limit=REVIEW_BATCH_LIMIT-len(reviews))
                    if not partial.reviews:
                        batch=ReviewBatch(state.cursor_sequence,partial.head,tuple(reviews))
                        break
                    reviews.extend(partial.reviews)
                    after=partial.reviews[-1].sequence
                else:
                    batch=ReviewBatch(state.cursor_sequence,partial.head,tuple(reviews))
            self.review_backlog=len(batch.reviews)>1
            if self.result is not None:
                self.result.update(review_cursor_sequence=state.cursor_sequence,
                    review_head_sequence=batch.head.sequence,review_backlog=self.review_backlog)
            if not batch.reviews:
                self.review_observation=None
                return None,None,batch
            selected=self._review_priority(batch.reviews)
            source=self._verified_review(selected,batch.head)
            self.review_observation=dict(cursor_sequence=state.cursor_sequence,
                head_sequence=batch.head.sequence,review_sequence=selected.sequence,
                review_digest=selected.identity,backlog=self.review_backlog)
            return source,selected,batch
        except PilotError:
            raise
        except Exception:
            raise PilotError('review_queue_unavailable') from None

    def _refresh_review_report(self):
        if self.result is None:
            return
        if (type(self.review_cursor) is ReviewCursorStore
                and not self.review_cursor.path.exists()
                and not self.review_cursor.path.is_symlink()):
            # Reporting must never turn an open-market cursor failure into a
            # silent initialization that skips the unconsumed backlog.
            return
        try:
            state=self._review_state(opening=False)
            self.result.update(review_cursor_sequence=state.cursor_sequence,
                review_head_sequence=state.observed_head.sequence,review_backlog=self.review_backlog)
        except PilotError:
            pass

    def _advance_review(self,review,batch):
        if type(review) is not ReviewReference or type(batch) is not ReviewBatch:
            raise PilotError('review_queue_contract')
        if self.review_observation is None:
            raise PilotError('review_cursor_unavailable')
        if (review not in batch.reviews
                or self.review_observation.get('review_sequence')!=review.sequence
                or self.review_observation.get('review_digest')!=review.identity
                or self.review_observation.get('head_sequence')!=batch.head.sequence):
            raise PilotError('review_queue_contract')
        try:
            remaining=[item.sequence for item in batch.reviews if item!=review]
            next_pending=min(remaining) if remaining else batch.next_sequence
            advanced=None
            if type(self.review_cursor) is ReviewCursorStore:
                advanced=self.review_cursor.advance(expected_cursor=self.review_observation['cursor_sequence'],
                    review=review,head=batch.head,next_pending_sequence=next_pending)
            elif type(self.review_cursor) is ReviewCursorState:
                pinned=self.review_cursor
                if pinned.cursor_sequence!=self.review_observation['cursor_sequence']:
                    raise PilotError('review_cursor_unavailable')
                advanced=pinned.advanced(review,batch.head,next_pending_sequence=next_pending)
                self.review_cursor=advanced
            else:
                pinned=self.review_cursor
                if (pinned.cursor_sequence!=self.review_observation['cursor_sequence']
                        or pinned.observed_head.sequence!=self.review_observation['head_sequence']):
                    raise PilotError('review_cursor_unavailable')
                advanced=pinned.advanced(review,batch.head,next_pending_sequence=next_pending)
                self.review_cursor=ReviewCursor(advanced.cursor_sequence,advanced.observed_head,
                    advanced.updated_at)
            self.review_backlog=len(batch.reviews)>1
            self.review_observation=None
            if self.result is not None:
                self.result.update(review_cursor_sequence=advanced.cursor_sequence,
                    review_head_sequence=batch.head.sequence,review_backlog=self.review_backlog)
        except Exception:
            raise PilotError('review_cursor_unavailable') from None

    def _advance_verified_review(self,review,batch):
        try:
            self._advance_review(review,batch)
        except PilotError as error:
            return str(error)
        return None

    def _quotes(self,symbols):
        raw=self.snapshots(sorted(set(symbols))) if symbols else {}
        if set(raw)!=set(symbols):raise PilotError('required_quotes_unavailable')
        return raw,tuple(Quote(s,str(v.bid),str(v.ask),v.quote_at,v.received_at) for s,v in sorted(raw.items()))

    def _position_quote_symbols(self):
        held = {p.symbol for p in self.book.snapshot().account.positions}
        pending_buys = {row['intent']['symbol'] for row in self.ledger.all_orders()
                        if row['state'] in ACTIVE and row['intent']['side'] == 'buy'}
        return held | pending_buys

    def _closing_quotes(self, symbols):
        if self.quote_reader is None:
            return self._quotes(symbols)[1]
        quotes = self.quote_reader(sorted(set(symbols))) if symbols else {}
        if (set(quotes) != set(symbols)
                or any(type(quote) is not Quote or quote.symbol != symbol for symbol, quote in quotes.items())):
            raise PilotError('required_quotes_unavailable')
        return tuple(quotes[symbol] for symbol in sorted(quotes))

    def _view(self,cycle,quotes,symbol,control):
        return prepare_native_risk_view(book=self.book,ledger=self.ledger,baselines=self.baselines,
            cycle=cycle,quotes=quotes,symbol=symbol,operator_state=RiskState(
                pause_entries=control.pause_entries,halt_orders=control.halt_orders),calendar=self.calendar,now=self.now())

    def _sources(self,view,cycle,control):
        return NativeEntrySources(view,cycle,self.book,self.baselines,self.decisions,self.sources,
            control,self.limits,self.calendar)

    def _pending_close(self,rows):
        from .repair_orders import repair_rows
        for row in rows:
            if row.get('native_stop') is None:continue
            for slot,repair in [(row['native_stop'],None)]+[(r,r['identity']) for r in repair_rows(row)]:
                close=slot.get('close')
                if close and not close.get('recovery',{}).get('complete'):
                    return row['intent_id'],repair
        return None

    def tick(self):
        # No implicit state initialization/reset is permitted in a running tick.
        try:
            with _exclusive(self.lock_path):
                try:self.continuity()
                except Exception:return self._report('continuity_unavailable')
                try:self.authorization.verify(policy=self.policy,limits=self.limits,now=self.now(),allow_expired=True)
                except Exception:return self._report('authorization_unavailable')
                pending=self._pending_close(self.ledger.all_orders())
                if pending is None:return self._tick_locked()
            # CloseCompensator owns the same global lock; never nest it.
            from .compensation import CloseCompensator
            helper=CloseCompensator(broker=self.broker,ledger=self.ledger,reconciler=self.reconciler,
                controls=self.controls,decisions=self.decisions,repair_decisions=self.repair_decisions,
                policy=self.policy,limits=self.limits,calendar=self.calendar)
            def quotes():
                return self._closing_quotes(self._position_quote_symbols())
            result=helper.advance(pending[0],target_repair_id=pending[1],baselines=self.baselines,quotes=quotes)
            return self._report('close_recovery',reasons=(result.status,))
        except Exception:return self._report('cycle_unavailable')

    def _tick_locked(self):
        self.review_backlog=False
        control=self.controls.read(now=self.now())
        # GET recovery always precedes any new admission. Expiry never resolves
        # a claimed submission. Existing broker stops survive pause/halt.
        from .repair_orders import RepairPaperReader,repair_rows,retire_repair
        from .native_reconciler import _settled
        initial_groups=project_groups(self.ledger.all_orders())
        for row in self.ledger.all_orders():
            if row.get('native_entry') is not None and row['state']=='reserved':
                retire_unsent_entry(self.ledger,row['intent_id'],now=self.now())
            native=row.get('native_stop')
            if (native is not None and row['submission_claimed_at'] is not None
                    and not _settled(native) and not initial_groups[row['intent_id']].settled):
                NativeEntryRecovery(self.broker).cancel_entry(self.ledger,row['intent_id'],
                    controls=self.controls,control_snapshot=control,calendar=self.calendar)
                for repair in repair_rows(self.ledger.load(row['intent_id'])):
                    if repair['state']=='reserved' and self.now()>=utc_time(repair['expires_at']):
                        retire_repair(self.ledger,row['intent_id'],repair['identity'],
                            expected_sha256=_hash(_json(self.ledger.all_orders())),reason='expired',now=self.now())
                    if repair['submission_claimed_at'] is not None:
                        RepairPaperReader(self.broker).recover(self.ledger,row['intent_id'],repair['identity'])
        cycle=self.reconciler.refresh()
        close_recheck=False
        if cycle.findings==('equity_mismatch',):
            now=self.now()
            session=self.calendar.at(now)
            if session is not None and timedelta(0)<session.closes-now<=timedelta(seconds=30):
                # Separate broker reads can straddle a price change. Take one new
                # complete snapshot under the same lock while the close window
                # is still open. Both attempts remain in the reconciliation log.
                cycle=self.reconciler.refresh()
                close_recheck=True
        if not cycle.ready_for_risk:
            if cycle.findings == ('native_protection_out_of_session_exposure',):
                now = self.now()
                if self.calendar.at(now) is None:
                    # Preserve reconciled equity and the book prefix while the
                    # protection warning continues to veto order admission.
                    self.baselines.observe_accounting(book=self.book, ledger=self.ledger,
                                                      cycle=cycle, calendar=self.calendar, now=now)
            return self._repair_or_wait(cycle,control)
        self.baselines.observe(book=self.book,cycle=cycle,calendar=self.calendar,now=self.now())
        session=self.calendar.at(self.now())
        if session is None:
            try:self._review_cursor(opening=False)
            except Exception:return self._report('review_cursor_unavailable',cycle=cycle)
            return self._report('market_closed',cycle=cycle)
        if control.halt_orders:return self._report('orders_halted',cycle=cycle)
        closing=self._account_risk_close(cycle,control)
        if closing is not None:return closing
        if close_recheck:return self._report('risk_veto',reasons=('close_account_recheck',),cycle=cycle)
        try:self.authorization.verify(policy=self.policy,limits=self.limits,now=self.now())
        except Exception:return self._report('trial_complete',cycle=cycle)
        return self._open_reviews(cycle=cycle,control=control)

    def _open_reviews(self,*,cycle,control):
        """Process a bounded number of verified reviews in one cycle.

        Every review still gets its own pinned replay, freshness checks,
        strategy binding, quote reads and independent risk evaluation. Only
        safe non-action outcomes (hold, stale, cooldown, duplicate) are
        consumed in sequence; the first order attempt, veto, missing input or
        operator-control change ends the batch immediately.
        """
        processed=0;last=None
        while processed<OPEN_REVIEW_BATCH_LIMIT:
            if processed:
                try:current=self.controls.read(now=self.now())
                except Exception:return self._report('cycle_unavailable',cycle=cycle)
                if current.digest!=control.digest:break
            try:source,review,batch=self._next_review(opening=True,cycle=cycle)
            except PilotError as error:
                status=str(error)
                if status not in REVIEW_FAILURE_STATUSES:status='review_queue_unavailable'
                return self._report(status,cycle=cycle)
            except Exception:return self._report('review_queue_unavailable',cycle=cycle)
            if source is None:
                if last is None:return self._report('waiting_for_model',cycle=cycle)
                return self._report(last['status'],**last['kwargs'],cycle=cycle)
            outcome=self._process_review(source,review,batch,cycle,control)
            processed+=1
            if outcome['stop']:
                report_cycle=None if outcome.get('detach_cycle') is True else cycle
                return self._report(outcome['status'],**outcome['kwargs'],cycle=report_cycle)
            last=outcome
        if last is None:return self._report('waiting_for_model',cycle=cycle)
        return self._report(last['status'],**last['kwargs'],cycle=cycle)

    def _process_review(self,source,review,batch,cycle,control):
        proof=source.read()
        q=proof['quant']['record'];symbol=q['symbol'];model=proof['model']['record']
        now=self.now().timestamp()
        if (model['historical'] is not False or model['input_current_at_review'] is not True
                or not q['generated_at'] <= model['generated_at'] <= now
                or not 0 <= now - q['bar_ends_at'] <= 1020):
            failed=self._advance_verified_review(review,batch)
            if failed is not None:return dict(status=failed,kwargs={},stop=True)
            return dict(status='expired',kwargs=dict(symbol=symbol,reasons=('model_input_stale',)),stop=False)
        if strategy_digest(source)!=self.policy.policy.strategy_sha256:
            failed=self._advance_verified_review(review,batch)
            if failed is not None:return dict(status=failed,kwargs={},stop=True)
            return dict(status='risk_veto',kwargs=dict(symbol=symbol,reasons=('strategy_changed',)),stop=True)
        action=model['receipt']['action']
        records=self.ledger.all_orders()
        groups=project_groups(records)
        owned=[g for g in groups.values() if g.symbol==symbol and g.remaining_quantity>0 and g.parent_terminal]
        closing=bool(owned) and action=='sell' and q['exit_candidate']
        if not closing and (action!='buy' or not q['entry_candidate']):
            failed=self._advance_verified_review(review,batch)
            if failed is not None:return dict(status=failed,kwargs={},stop=True)
            return dict(status='observing_signal',
                kwargs=dict(symbol=symbol,action='hold' if owned else 'wait'),stop=False)
        symbols={p.symbol for p in self.book.snapshot().account.positions}|{symbol}
        symbols|={r['intent']['symbol'] for r in records if r['state'] in ACTIVE}
        try:
            if closing:quotes=self._closing_quotes(symbols)
            else:raw,quotes=self._quotes(symbols)
            view=self._view(cycle,quotes,symbol,control)
        except Exception:return dict(status='inputs_unavailable',kwargs=dict(symbol=symbol),stop=True)
        if closing:
            plan=prepare_close(ledger=self.ledger,prepared=view,family_id=owned[0].family_id,
                calendar=self.calendar,now=self.now(),reason='quantitative')
            frame=capture_close_decision(ledger=self.ledger,prepared=plan,source=source,
                policy=self.policy,controls=control,limits=self.limits,calendar=self.calendar,now=self.now())
            decision=self.decisions.append(frame,sources=self.sources,ledger=self.ledger)
            outcome=decision.read()['outcome']
            if outcome['action']=='sell':
                NativeCloseGateway(self.broker).request(self.ledger,plan,decision=decision,journal=self.decisions,
                    controls=self.controls,control_snapshot=control,limits=self.limits,calendar=self.calendar,
                    book=self.book,baselines=self.baselines,sources=self.sources)
                return dict(status='close_requested',kwargs=dict(symbol=symbol,action='sell'),stop=True,detach_cycle=True)
            failed=self._advance_verified_review(review,batch)
            if failed is not None:return dict(status=failed,kwargs={},stop=True)
            return dict(status='risk_veto',kwargs=dict(symbol=symbol,reasons=outcome['vetoes']),stop=True)
        now=self.now();day=now.astimezone(ZoneInfo('America/New_York')).date()
        entries=[r for r in self.ledger.all_orders() if r.get('native_entry') is not None
            and utc_time(r['created_at']).astimezone(ZoneInfo('America/New_York')).date()==day]
        if len(entries)>=self.policy.policy.max_daily_entries:
            failed=self._advance_verified_review(review,batch)
            if failed is not None:return dict(status=failed,kwargs={},stop=True)
            return dict(status='daily_entry_limit',kwargs=dict(symbol=symbol),stop=True)
        if recent_same_symbol_entry(records,symbol=symbol,now=now):
            failed=self._advance_verified_review(review,batch)
            if failed is not None:return dict(status=failed,kwargs={},stop=True)
            return dict(status='symbol_cooldown',kwargs=dict(symbol=symbol),stop=False)
        identity=_hash(_json(['paper-pilot-entry-v2',symbol,q['bar_ends_at'],strategy_digest(source),
            source.read()['model']['digest']]))
        if any(r['intent_id']==identity for r in self.ledger.all_orders()):
            failed=self._advance_verified_review(review,batch)
            if failed is not None:return dict(status=failed,kwargs={},stop=True)
            return dict(status='signal_already_processed',kwargs=dict(symbol=symbol),stop=False)
        ask=Decimal(str(raw[symbol].ask));tick=Decimal('.01') if ask>=1 else Decimal('.0001')
        price=ask.quantize(tick,rounding=ROUND_DOWN)
        stop=(price*Decimal('.98')).quantize(tick,rounding=ROUND_DOWN)
        qty=int(Decimal('750')/price)
        if qty<1 or stop<=0:
            failed=self._advance_verified_review(review,batch)
            if failed is not None:return dict(status=failed,kwargs={},stop=True)
            return dict(status='whole_share_budget',kwargs=dict(symbol=symbol),stop=True)
        intent=OrderIntent(identity,symbol,'buy',qty,price,stop,now+timedelta(seconds=20))
        frame=capture_decision(source=source,prepared=view,intent=intent,policy=self.policy,controls=control,
            limits=self.limits,calendar=self.calendar,now=now,requested_action='buy',authorization_sha256=self.authorization.digest)
        decision=self.decisions.append(frame,sources=self.sources,ledger=self.ledger)
        outcome=decision.read()['outcome']
        if outcome['action']!='buy':
            failed=self._advance_verified_review(review,batch)
            if failed is not None:return dict(status=failed,kwargs={},stop=True)
            return dict(status='risk_veto',kwargs=dict(symbol=symbol,reasons=outcome['vetoes']),stop=True)
        admit_entry(self.ledger,intent,decision=decision,sources=self._sources(view,cycle,control),now=self.now(),time_in_force='gtc')
        cycle=self.reconciler.refresh();raw,quotes=self._quotes(symbols);view=self._view(cycle,quotes,symbol,control)
        row=NativePaperGateway(self.broker).submit(self.ledger,identity,controls=self.controls,
            control_snapshot=control,market_price_usd=str(raw[symbol].price),market_at=raw[symbol].trade_at,
            entry_sources=self._sources(view,cycle,control))
        self.decisions.observe_order(decision.sequence,ledger=self.ledger)
        if row is not None:
            return dict(status='entry_submitted',kwargs=dict(symbol=symbol,action='buy'),stop=True,detach_cycle=True)
        failed=self._advance_verified_review(review,batch)
        if failed is not None:return dict(status=failed,kwargs={},stop=True)
        return dict(status='entry_not_sent',kwargs=dict(symbol=symbol),stop=True)

    def _account_risk_close(self,cycle,control):
        baseline=self.baselines.replay();account=self.book.snapshot().account
        marked_equity=account.equity_usd
        marked_trigger=account_loss_trigger(day_start_equity_usd=baseline.day_start_equity_usd,
            high_water_equity_usd=baseline.high_water_equity_usd,equity=marked_equity,limits=self.limits)
        # Pause immediately when broker marks already cross a hard limit. Missing
        # exit quotes may prevent the close request, but must not re-enable entries.
        if marked_trigger and not control.pause_entries:
            control=self.controls.update(expected_revision=control.revision,pause_entries=True,
                halt_orders=False,reason='fault_review',now=self.now())
        positions=account.positions
        quotes=self._closing_quotes({p.symbol for p in positions}) if positions else ()
        quote_by_symbol={q.symbol:q for q in quotes}
        with localcontext() as ctx:
            ctx.prec=40
            liquidation_equity=account.cash_usd+sum((p.quantity*min(p.reference_price_usd,quote_by_symbol[p.symbol].bid)
                for p in positions),Decimal(0))
            risk_equity=min(marked_equity,liquidation_equity)
            triggered=account_loss_trigger(day_start_equity_usd=baseline.day_start_equity_usd,
                high_water_equity_usd=baseline.high_water_equity_usd,equity=risk_equity,limits=self.limits)
        if not triggered:return None
        if not control.pause_entries:
            control=self.controls.update(expected_revision=control.revision,pause_entries=True,
                halt_orders=False,reason='fault_review',now=self.now())
        groups=project_groups(self.ledger.all_orders())
        targets=[g for g in groups.values() if g.parent_terminal and g.remaining_quantity>0]
        if not targets:return self._report('account_loss_limit',cycle=cycle)
        target=sorted(targets,key=lambda g:g.symbol)[0]
        view=self._view(cycle,quotes,target.symbol,control)
        plan=prepare_close(ledger=self.ledger,prepared=view,family_id=target.family_id,
            calendar=self.calendar,now=self.now(),reason='account_risk')
        frame=capture_close_decision(ledger=self.ledger,prepared=plan,source=None,policy=self.policy,
            controls=control,limits=self.limits,calendar=self.calendar,now=self.now())
        decision=self.decisions.append(frame,ledger=self.ledger)
        if decision.read()['outcome']['action']!='sell':
            return self._report('risk_veto',symbol=target.symbol,reasons=decision.read()['outcome']['vetoes'],cycle=cycle)
        NativeCloseGateway(self.broker).request(self.ledger,plan,decision=decision,journal=self.decisions,
            controls=self.controls,control_snapshot=control,limits=self.limits,calendar=self.calendar,
            book=self.book,baselines=self.baselines)
        return self._report('close_requested',symbol=target.symbol,action='sell')

    def _repair_or_wait(self,cycle,control):
        # Standalone replacement protection only after actual terminal evidence
        # and complete accounting. The dedicated builder and sender own checks.
        from .repair_protection import prepare_repair
        from .repair_orders import reserve_repair
        from .repair_execution import RepairPaperGateway
        groups=project_groups(self.ledger.all_orders())
        targets=[g for g in groups.values() if g.parent_terminal and g.child_terminal
            and g.remaining_quantity>0 and g.available_quantity==g.remaining_quantity]
        if not targets or control.halt_orders or self.calendar.at(self.now()) is None:
            return self._report('reconciliation_pending',reasons=cycle.findings,cycle=cycle)
        if not control.pause_entries:
            control=self.controls.update(expected_revision=control.revision,pause_entries=True,
                halt_orders=False,reason='fault_review',now=self.now())
        self.baselines.observe_accounting(book=self.book,ledger=self.ledger,cycle=cycle,calendar=self.calendar,now=self.now())
        quotes=self._closing_quotes(self._position_quote_symbols())
        family=targets[0].family_id
        plan=prepare_repair(book=self.book,ledger=self.ledger,baselines=self.baselines,cycle=cycle,
            quotes=quotes,family_id=family,operator_state=RiskState(pause_entries=True),
            calendar=self.calendar,limits=self.limits,now=self.now())
        decision=self.repair_decisions.record(plan,ledger=self.ledger,book=self.book,baselines=self.baselines,
            controls=control,calendar=self.calendar,limits=self.limits)
        reservation=reserve_repair(ledger=self.ledger,plan=plan,book=self.book,baselines=self.baselines,
            calendar=self.calendar,limits=self.limits,now=self.now(),decision=decision,journal=self.repair_decisions)
        result=RepairPaperGateway(self.broker).submit(self.ledger,family,reservation.repair_id,journal=self.repair_decisions,
            book=self.book,baselines=self.baselines,controls=self.controls,control_snapshot=control,
            calendar=self.calendar,limits=self.limits)
        return self._report(repair_status(result),symbol=targets[0].symbol)
