from dataclasses import replace
from datetime import datetime, timedelta, timezone
import hashlib,importlib,json,unittest
from unittest.mock import patch
from types import SimpleNamespace
from copy import deepcopy
from urllib.parse import urlsplit
from paperbot_us.broker import HttpReply
from paperbot_us.data import Calendar, Session

import test_native_admission
from paperbot_us.orders import _json,_hash,_base
from paperbot_us.risk import Quote, RiskLimits


class PilotScheduleTests(unittest.TestCase):
    def setUp(self):
        self.calendar = Calendar(
            [
                Session.from_alpaca(dict(date='2026-11-23', open='09:30', close='16:00')),
                Session.from_alpaca(dict(date='2026-11-27', open='09:30', close='13:00')),
            ],
            start='2026-11-23', end='2026-11-27',
        )
        self.open = datetime(2026, 11, 23, 14, 30, tzinfo=timezone.utc)
        self.close = datetime(2026, 11, 23, 21, tzinfo=timezone.utc)

    def delay(self, status, finished_at, cycle_seconds, account_seconds=None, reasons=()):
        from paperbot_us.pilot_runner import _next_check_delay

        return _next_check_delay(status, calendar=self.calendar,
                                 started_at=finished_at-timedelta(seconds=cycle_seconds),
                                 finished_at=finished_at, cycle_seconds=cycle_seconds,
                                 account_seconds=account_seconds, reasons=reasons)

    def test_out_of_session_check_wakes_at_the_calendar_open(self):
        status = 'reconciliation_pending'
        self.assertEqual(self.delay(status, self.open-timedelta(seconds=51), 8), 51)
        self.assertEqual(self.delay(status, self.open-timedelta(seconds=2), 8), 5)
        self.assertEqual(self.delay(status, self.open-timedelta(minutes=32), 8), 900)
        holiday = datetime(2026, 11, 26, 14, 29, tzinfo=timezone.utc)
        self.assertEqual(self.delay(status, holiday, 8), 900)

    def test_observation_started_before_open_gets_an_immediate_followup(self):
        self.assertEqual(self.delay('reconciliation_pending', self.open+timedelta(seconds=3), 8), 5)
        self.assertEqual(self.delay('observing_signal', self.open+timedelta(seconds=18), 8), 180)

    def test_unavailable_account_snapshot_retries_without_skipping_the_open(self):
        status = 'reconciliation_pending'
        unavailable = ('reconciliation_unavailable',)
        premarket = self.open-timedelta(minutes=9)
        self.assertEqual(self.delay(status, premarket, 25, reasons=unavailable), 30)
        self.assertEqual(self.delay(status, self.open-timedelta(seconds=19), 25, reasons=unavailable), 19)
        self.assertEqual(self.delay(status, self.open+timedelta(minutes=14), 25, reasons=unavailable), 30)
        self.assertEqual(self.delay(status, self.close-timedelta(seconds=10), 25, reasons=unavailable), 15)
        self.assertEqual(self.delay(status, premarket, 25, reasons=('native_protection_out_of_session_exposure',)), 540)

    def test_next_close_check_targets_the_account_receipt_time(self):
        # Quote and decision work continued 26 seconds after the account read.
        # Aim for the receipt at close minus 15s, even if the cycle ends later.
        wait = self.delay('inputs_unavailable', self.close-timedelta(seconds=90), 65, 39)
        self.assertEqual(wait, 36)
        self.assertEqual(90-wait-39, 15)
        self.assertEqual(self.delay('cycle_unavailable', self.close-timedelta(seconds=126), 32), 79)
        self.assertEqual(self.delay('observing_signal', self.close-timedelta(seconds=250), 90), 145)
        self.assertEqual(self.delay('observing_signal', self.close-timedelta(seconds=1000), 32), 180)
        self.assertEqual(self.delay('observing_signal', self.close-timedelta(seconds=10), 32), 15)
        self.assertEqual(self.delay('market_closed', self.close+timedelta(seconds=30), 32), 900)
        self.assertEqual(self.delay('entry_submitted', self.close+timedelta(seconds=30), 32), 5)


class PilotTests(unittest.TestCase):
    def setUp(self):
        self.m=importlib.import_module('paperbot_us.pilot')
        self.f=test_native_admission.NativeAdmissionTests();self.f.setUp();self.addCleanup(self.f.doCleanups)
        self.root=self.f.d.root;self.now=self.f.n.now
        self.path=self.root/'pilot.json'
        self.value=dict(schema=1,kind='experimental_paper_pilot',mode='paper',capital_usd=10000,
            approved_at=self.now.isoformat(),expires_at=(self.now+timedelta(days=30)).isoformat(),
            strategy_sha256=self.f.policy.policy.strategy_sha256,
            risk_limits_sha256=self.f.policy.policy.risk_limits_sha256,
            formal_strategy_accepted=False,live_authorized=False)
        self.save()

    def save(self):
        self.path.write_text(_json(self.value),encoding='utf-8')
        self.digest=hashlib.sha256(self.path.read_bytes()).hexdigest()
        self.policy=replace(self.f.policy,policy=replace(self.f.policy.policy,acceptance_sha256=self.digest))
        self.approval=self.m.PilotAuthorization(self.path,self.digest)

    def test_explicit_pilot_is_separate_from_formal_strategy_acceptance(self):
        result=self.approval.verify(policy=self.policy,limits=self.f.limits,now=self.now)
        self.assertEqual(result['mode'],'paper');self.assertFalse(result['formal_strategy_accepted'])

    def test_expired_modified_live_or_different_risk_pilot_is_refused(self):
        for key,value in (('mode','live'),('formal_strategy_accepted',True),('capital_usd',40000),
                          ('risk_limits_sha256','f'*64)):
            with self.subTest(key=key):
                old=dict(self.value);self.value[key]=value;self.save()
                with self.assertRaises(self.m.PilotError):self.approval.verify(policy=self.policy,limits=self.f.limits,now=self.now)
                self.value=old
        self.save()
        with self.assertRaises(self.m.PilotError):self.approval.verify(policy=self.policy,limits=self.f.limits,now=self.now+timedelta(days=31))
        self.path.write_text('{}')
        with self.assertRaises(self.m.PilotError):self.approval.verify(policy=self.policy,limits=self.f.limits,now=self.now)

    def test_abandoned_never_sent_entry_releases_its_own_reservation_only(self):
        row=self.f.admit();self.now+=timedelta(seconds=21)
        retired=self.m.retire_unsent_entry(self.f.ledger,row['intent_id'],now=self.now)
        self.assertEqual(retired['state'],'expired');self.assertIsNone(retired['submission_claimed_at'])
        self.assertIsNotNone(retired['native_stop']);self.assertEqual(len(self.f.ledger.all_orders()),2)

    def test_unknown_submissions_are_never_retired_or_resent(self):
        self.f.admit()
        from paperbot_us.native_admission import claim_entry
        cycle=self.f.n.reconciler.refresh()
        view=self.f.f.m.prepare_native_risk_view(book=self.f.f.book,ledger=self.f.ledger,
            baselines=self.f.f.baselines,cycle=cycle,quotes=self.f.quotes,symbol=self.f.d.symbol,
            operator_state=self.f.view.state,calendar=self.f.f.calendar,now=self.now)
        claim_entry(self.f.ledger,self.f.intent.intent_id,sources=replace(self.f.inputs,prepared=view,cycle=cycle),now=self.now)
        self.now+=timedelta(seconds=40)
        self.assertIsNone(self.m.retire_unsent_entry(self.f.ledger,self.f.intent.intent_id,now=self.now))
        self.assertEqual(self.f.ledger.load(self.f.intent.intent_id)['state'],'submission_unknown')

    def test_pilot_entry_keeps_broker_protective_stop_good_until_cancelled(self):
        row=self.f.m.admit_entry(self.f.ledger,self.f.intent,decision=self.f.receipt,
            sources=self.f.inputs,now=self.now,time_in_force='gtc')
        self.assertEqual(row['native_stop']['plan']['time_in_force'],'gtc')
        self.assertEqual(row['state'],'reserved')

    def test_runtime_uses_real_native_admission_and_one_shot_gateway(self):
        p=self.f
        coordinator=self.m.PilotCoordinator(broker=p.n.broker,ledger=p.ledger,book=p.f.book,
            baselines=p.f.baselines,controls=p.d.controls,decisions=p.d.store,
            repair_decisions=None,reconciler=p.n.reconciler,policy=self.policy,authorization=self.approval,
            continuity=lambda:None,sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,
            snapshots=lambda symbols:{},clock=lambda:self.now)
        # A missing provider quote must stop before reservation/network, while
        # the account observation still completes and explains the veto.
        with patch.object(p.d.sources.bridge,'latest_review',return_value=p.source):
            result=coordinator.tick()
        self.assertEqual(result['status'],'inputs_unavailable')
        self.assertFalse(result['formal_strategy_accepted']);self.assertEqual(len(p.ledger.all_orders()),1)

    def test_offsession_accounting_advances_risk_history_without_enabling_entries(self):
        p = self.f
        self.now = p.n.now = max(s.closes for s in p.f.calendar.sessions.values()) + timedelta(seconds=1)
        coordinator = self.m.PilotCoordinator(
            broker=p.n.broker, ledger=p.ledger, book=p.f.book, baselines=p.f.baselines,
            controls=p.d.controls, decisions=p.d.store, repair_decisions=None,
            reconciler=p.n.reconciler, policy=self.policy, authorization=self.approval,
            continuity=lambda:None, sources=p.d.sources, calendar=p.f.calendar,
            limits=p.limits, snapshots=lambda symbols:self.fail('unexpected quote request'),
            clock=lambda:self.now)
        previous = p.f.baselines.replay()
        first_call = len(p.n.calls)
        result = coordinator.tick()
        self.assertEqual(result['status'],'reconciliation_pending')
        self.assertEqual(result['reasons'],['native_protection_out_of_session_exposure'])
        self.assertTrue(result['accounting_ok'])
        self.assertEqual(coordinator.account_received_at,p.f.book.snapshot().account.received_at)
        current = p.f.baselines.replay()
        self.assertGreater(current.book_sequence,previous.book_sequence)
        self.assertEqual(current.book_sequence,p.f.book.snapshot().receipt.sequence)
        self.assertFalse(current.entries_ready)
        self.assertIn('native_cleanup_only',current.findings)
        self.assertTrue(p.n.calls[first_call:])
        self.assertTrue(all(method=='GET' for method,_ in p.n.calls[first_call:]))

        # A genuinely mismatched broker view does not advance the risk archive.
        p.n.positions[0]['qty_available'] = '5'
        self.now += timedelta(seconds=1)
        p.n.now = self.now
        result = coordinator.tick()
        self.assertEqual(result['status'],'reconciliation_pending')
        self.assertIn('available_share_mismatch',result['reasons'])
        self.assertEqual(p.f.baselines.replay(),current)

    def test_continuity_failure_prevents_all_broker_requests(self):
        p=self.f;calls=[]
        def broken():raise OSError('PRIVATE_SEED')
        coordinator=self.m.PilotCoordinator(broker=p.n.broker,ledger=p.ledger,book=p.f.book,
            baselines=p.f.baselines,controls=p.d.controls,decisions=p.d.store,repair_decisions=None,
            reconciler=p.n.reconciler,policy=self.policy,authorization=self.approval,continuity=broken,
            sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,snapshots=lambda symbols:{},clock=lambda:self.now)
        with patch.object(p.n.broker,'_request',side_effect=lambda *a,**k:calls.append(a)):
            result=coordinator.tick()
        self.assertEqual(calls,[]);self.assertEqual(result['status'],'continuity_unavailable')
        self.assertNotIn('PRIVATE',_json(result))

    def test_near_close_equity_mismatch_retries_full_read_once(self):
        p=self.f
        session=p.f.calendar.at(self.now)
        self.now=p.n.now=session.closes-timedelta(seconds=15)
        p.n.f.parent['updated_at']=self.now.isoformat()
        p.n.f.child['updated_at']=self.now.isoformat()
        p.n.visible=[deepcopy(p.n.f.child)]
        original=p.n.broker._transport
        equity=iter(('9999','10000'))
        request_count=0

        def transport(method,url,headers,body):
            nonlocal request_count
            result=original(method,url,headers,body)
            if urlsplit(url).path=='/v2/account':
                request_count+=1
                return HttpReply(200,{**p.n.account,'equity':next(equity)})
            return result

        first=len(p.n.calls)
        with patch.object(p.n.broker,'_transport',side_effect=transport), \
                patch.object(p.d.sources.bridge,'latest_review') as evaluate:
            result=self.coordinator().tick()
        self.assertEqual(request_count,2)
        evaluate.assert_not_called()
        self.assertTrue(result['accounting_ok'])
        self.assertEqual(result['reasons'],['close_account_recheck'])
        self.assertTrue(all(method=='GET' for method,_ in p.n.calls[first:]))
        self.assertTrue(p.f.book.snapshot().receipt.result.reconciled)
        self.assertEqual(p.f.baselines.replay().book_sequence,p.f.book.snapshot().receipt.sequence)
        state,_,_=p.f.baselines._load()
        self.assertFalse(state['checkpoint']['disputed'])
        self.assertEqual(state['checkpoint']['observed_at'],self.now.isoformat())

    def test_near_close_equity_retry_remains_vetoed_on_second_mismatch(self):
        p=self.f
        session=p.f.calendar.at(self.now)
        self.now=p.n.now=session.closes-timedelta(seconds=15)
        p.n.f.parent['updated_at']=self.now.isoformat()
        p.n.f.child['updated_at']=self.now.isoformat()
        p.n.visible=[deepcopy(p.n.f.child)]
        p.n.account['equity']='9999'
        first=len(p.n.calls)
        result=self.coordinator().tick()
        calls=p.n.calls[first:]
        self.assertEqual(calls.count(('GET','/v2/account')),2)
        self.assertTrue(all(method=='GET' for method,_ in calls))
        self.assertFalse(result['accounting_ok'])
        self.assertEqual(result['status'],'reconciliation_pending')
        self.assertEqual(result['reasons'],['equity_mismatch'])

    def test_equity_mismatch_outside_close_window_gets_no_retry(self):
        p=self.f
        self.assertTrue(p.n.reconciler.refresh().ready_for_risk)
        baseline=p.f.book.snapshot()
        p.n.account['equity']='9999'
        first=len(p.n.calls)
        result=self.coordinator().tick()
        self.assertEqual(p.n.calls[first:].count(('GET','/v2/account')),1)
        self.assertFalse(result['accounting_ok'])
        self.assertEqual(result['reasons'],['equity_mismatch'])
        self.assertIn('last_verified_account',result)
        self.assertGreater(result['last_verified_account']['account_observed_at'],0)
        self.assertEqual(result['last_verified_account']['positions_count'],
                         len(baseline.account.positions))

    def test_coordinator_sends_one_protected_paper_order_after_durable_decision(self):
        p=self.f;posts=[];original=p.n.broker._transport
        def transport(method,url,headers,body):
            if method!='POST':return original(method,url,headers,body)
            posts.append(body);self.assertEqual(urlsplit(url).netloc,'paper-api.alpaca.markets')
            rows=p.ledger.all_orders();owned=next(r for r in rows if r['client_order_id']==body['client_order_id'])
            self.assertEqual(owned['state'],'submission_unknown')
            self.assertGreater(p.d.store.verify()['decisions'],1)
            parent,child=deepcopy(p.n.f.parent),deepcopy(p.n.f.child)
            common=dict(symbol=body['symbol'],qty=body['qty'],filled_qty='0',filled_avg_price=None,
                filled_at=None,created_at=self.now.isoformat(),updated_at=self.now.isoformat(),time_in_force=body['time_in_force'])
            parent.update(**common,id='00000000-0000-4000-8000-000000000061',status='new',
                limit_price=body['limit_price'],client_order_id=body['client_order_id'])
            child.update(**common,id='00000000-0000-4000-8000-000000000062',status='held',
                stop_price=body['stop_loss']['stop_price'],group_id=parent['id'])
            parent['legs']=[child];return HttpReply(201,parent)
        p.n.broker._transport=transport
        def quotes(symbols):
            return {s:SimpleNamespace(bid=150 if s=='AAPL' else 101.84,
                ask=150.1 if s=='AAPL' else 101.85,price=150.05 if s=='AAPL' else 101.85,
                quote_at=self.now,trade_at=self.now,received_at=self.now) for s in symbols}
        c=self.m.PilotCoordinator(broker=p.n.broker,ledger=p.ledger,book=p.f.book,
            baselines=p.f.baselines,controls=p.d.controls,decisions=p.d.store,repair_decisions=None,
            reconciler=p.n.reconciler,policy=self.policy,authorization=self.approval,continuity=lambda:None,
            sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,snapshots=quotes,
            quote_reader=lambda _:self.fail('entry requested close-only quotes'),clock=lambda:self.now)
        with patch.object(p.d.sources.bridge,'latest_review',return_value=p.source):result=c.tick()
        self.assertEqual(result['status'],'entry_submitted',result)
        self.assertEqual(len(posts),1);self.assertEqual(posts[0]['order_class'],'oto')
        self.assertIn('stop_loss',posts[0]);self.assertFalse(result['live_authorized'])
        report=c._report('observing_signal',cycle=p.cycle)
        # A changed ledger invalidates the old cycle; use a fresh fixture's
        # proven current cycle to check displayed account arithmetic separately.

    def test_reconciled_projection_shows_actual_held_shares_and_book_profit(self):
        p=self.f
        c=self.m.PilotCoordinator(broker=p.n.broker,ledger=p.ledger,book=p.f.book,
            baselines=p.f.baselines,controls=p.d.controls,decisions=p.d.store,repair_decisions=None,
            reconciler=p.n.reconciler,policy=self.policy,authorization=self.approval,continuity=lambda:None,
            sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,snapshots=lambda s:{},clock=lambda:self.now)
        result=c._report('observing_signal',cycle=p.cycle)
        self.assertTrue(result['accounting_ok']);self.assertEqual(result['cash_usd'],9250)
        self.assertEqual(result['holdings'][0]['symbol'],'AAPL');self.assertEqual(result['holdings'][0]['quantity'],5)
        self.assertEqual(result['open_orders_count'],1);self.assertEqual(result['profit_usd'],0)

    def coordinator(self,snapshots=lambda symbols:{},**inputs):
        p=self.f
        return self.m.PilotCoordinator(broker=p.n.broker,ledger=p.ledger,book=p.f.book,
            baselines=p.f.baselines,controls=p.d.controls,decisions=p.d.store,repair_decisions=None,
            reconciler=p.n.reconciler,policy=self.policy,authorization=self.approval,continuity=lambda:None,
            sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,snapshots=snapshots,clock=lambda:self.now,
            **inputs)

    def test_expired_pilot_still_recovers_existing_orders_without_new_exposure(self):
        c=self.coordinator();self.now+=timedelta(days=31)
        with patch('paperbot_us.pilot.NativeEntryRecovery.cancel_entry') as recovery:
            result=c.tick()
        self.assertTrue(recovery.called);self.assertFalse(result['execution_enabled'])

    def test_account_loss_exit_is_independent_of_missing_or_other_symbol_model(self):
        p=self.f;p.n.positions[0].update(current_price='128',market_value='640')
        p.n.account.update(equity='9890')
        def quotes(symbols):
            return {s:SimpleNamespace(bid=128,ask=128.01,quote_at=self.now,trade_at=self.now,
                received_at=self.now,price=128) for s in symbols}
        c=self.coordinator(snapshots=quotes)
        with patch.object(p.d.sources.bridge,'latest_review',side_effect=OSError('model missing')) as model:
            with patch('paperbot_us.pilot.NativeCloseGateway.request') as close:
                result=c._tick_locked()
        self.assertEqual(result['status'],'close_requested');self.assertTrue(close.called)
        self.assertFalse(model.called)

    def test_account_loss_exit_uses_valid_quotes_without_recent_trades(self):
        p = self.f
        p.n.positions[0].update(current_price='128',market_value='640')
        p.n.account.update(equity='9890')
        reads = []

        def quotes(symbols):
            reads.append(symbols)
            return {s:Quote(s, '128', '128.01', self.now, self.now) for s in symbols}

        coordinator = self.coordinator(snapshots=lambda _:self.fail('exit requested trade snapshots'),
                                       quote_reader=quotes)
        with patch('paperbot_us.pilot.NativeCloseGateway.request') as request:
            result = coordinator.tick()
        self.assertEqual(result['status'], 'close_requested')
        self.assertEqual(reads, [['AAPL']])
        request.assert_called_once()

    def test_account_loss_does_not_cancel_existing_stop_with_missing_quotes(self):
        p = self.f
        p.n.positions[0].update(current_price='128',market_value='640')
        p.n.account.update(equity='9890')
        coordinator = self.coordinator(quote_reader=lambda symbols:{})
        first = len(p.n.calls)
        with patch('paperbot_us.pilot.NativeCloseGateway.request') as request:
            result = coordinator.tick()
        self.assertEqual(result['status'], 'cycle_unavailable')
        self.assertTrue(result['entries_paused'])
        request.assert_not_called()
        self.assertTrue(p.n.calls[first:])
        self.assertTrue(all(method=='GET' for method,_ in p.n.calls[first:]))
        stop = p.ledger.all_orders()[0]['native_stop']['stop']
        self.assertIn(stop['status'], ('new', 'accepted'))

    def test_stale_model_review_waits_without_fetching_order_market_inputs(self):
        p = self.f
        proof = p.source.read()
        proof['quant']['record']['bar_ends_at'] = (self.now-timedelta(minutes=18)).timestamp()
        reads = []
        coordinator = self.coordinator(snapshots=lambda symbols:reads.append(symbols) or {})
        with patch.object(p.d.sources.bridge, 'latest_review', return_value=SimpleNamespace(read=lambda:proof)):
            with patch('paperbot_us.pilot.NativePaperGateway.submit') as buy, \
                    patch('paperbot_us.pilot.NativeCloseGateway.request') as close:
                result = coordinator.tick()
        self.assertEqual(result['status'], 'waiting_for_model')
        self.assertEqual(result['reasons'], ['model_input_stale'])
        self.assertEqual(reads, [])
        buy.assert_not_called()
        close.assert_not_called()

    def test_protection_sender_not_sent_and_unknown_are_distinct_from_acknowledged(self):
        self.assertEqual(self.m.repair_status(SimpleNamespace(status='not_sent',request_sent=False)),
            'protection_repair_not_sent')
        self.assertEqual(self.m.repair_status(SimpleNamespace(status='submission_unknown',request_sent=True)),
            'protection_repair_unknown')


if __name__=='__main__':unittest.main()
