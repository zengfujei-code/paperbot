from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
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
        self.assertEqual(self.delay('observing_signal', self.open+timedelta(seconds=18), 8), 90)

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
        self.assertEqual(self.delay('observing_signal', self.close-timedelta(seconds=250), 90), 90)
        self.assertEqual(self.delay('observing_signal', self.close-timedelta(seconds=1000), 32), 90)
        self.assertEqual(self.delay('observing_signal', self.close-timedelta(seconds=10), 32), 15)
        self.assertEqual(self.delay('market_closed', self.close+timedelta(seconds=30), 32), 900)
        self.assertEqual(self.delay('entry_submitted', self.close+timedelta(seconds=30), 32), 5)

    def test_review_backlog_gets_a_five_second_followup(self):
        self.assertEqual(self.delay('observing_signal', self.open + timedelta(minutes=5), 8,
                                    reasons=('review_backlog',)), 5)


class PilotTests(unittest.TestCase):
    def setUp(self):
        self.m=importlib.import_module('paperbot_us.pilot')
        self.f=test_native_admission.NativeAdmissionTests();self.f.setUp();self.addCleanup(self.f.doCleanups)
        self.root=self.f.d.root;self.now=self.f.n.now
        self.path=self.root/'pilot.json'
        self.cursor=self.m.ReviewCursorStore(self.root/'review-cursor.sqlite')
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

    def review_cursor(self):
        from paperbot_us.review_queue import model_review_head
        head=model_review_head(self.f.d.sources.model_archive)
        return self.cursor.initialize(head)

    def pending_review_cursor(self):
        """Expose the fixture's existing verified review exactly once."""
        from paperbot_us.review_queue import ArchivePosition
        return self.cursor.initialize(ArchivePosition(0,'0'*64))

    def arm_review_cursor(self):
        """Pin a new review after the cursor's already-consumed history."""
        from paperbot_us.review_queue import model_review_head
        before=model_review_head(self.f.d.sources.model_archive)
        self.cursor.initialize(before)
        self.append_review(self.f.source)
        after=model_review_head(self.f.d.sources.model_archive)
        self.assertGreater(after.sequence,before.sequence)
        return self.cursor.read(current_head=after)

    def append_review(self,proof,*,action=None,symbol=None,generated_at=None):
        from paperbot_us import model_runner
        value=proof.read();model=deepcopy(value['model']['record']);quant=deepcopy(value['quant']['record'])
        if action is not None:
            model['receipt']['action']=action
            source=json.loads(model['request']['messages'][1]['content'])
            source['entry_candidate']=action=='buy'
            source['exit_candidate']=action=='sell'
            if symbol is not None:source['symbol']=symbol
            model['request']['messages'][1]['content']=_json(source)
        elif symbol is not None:
            source=json.loads(model['request']['messages'][1]['content']);source['symbol']=symbol
            model['request']['messages'][1]['content']=_json(source)
        model['generated_at']=generated_at if generated_at is not None else self.now.timestamp()
        model['request_started_at']=model['generated_at']
        # Production deduplicates by source bar; create a new source record with
        # its own identity, while preserving the already verified features.
        new_quant=deepcopy(quant)
        new_quant.update(identity=hashlib.sha256(('fixture-quant-'+str(model['generated_at'])).encode()).hexdigest(),
            generated_at=model['generated_at'],
            entry_candidate=action=='buy' if action is not None else quant['entry_candidate'],
            exit_candidate=action=='sell' if action is not None else quant['exit_candidate'])
        quant_archive=self.m.ObservationArchive(self.f.d.sources.quant_archive)
        saved_quant=quant_archive.append(new_quant)
        quant['identity']=saved_quant['identity'];value['quant']['digest']=saved_quant['audit_sha256']
        model['source_identity']=quant['identity'];model['source_sha256']=value['quant']['digest']
        attempt=deepcopy(value['attempt']['record'])
        # Reusing an archived attempt would create duplicate identities and is
        # correctly refused by the original verifier. Build a distinct attempt
        # while retaining the source decision and production receipt schema.
        model['attempt_identity']=hashlib.sha256(('fixture-attempt-'+new_quant['identity']).encode()).hexdigest()
        attempt.update(identity=model['attempt_identity'],generated_at=model['request_started_at'],
            request=model['request'],source_identity=model['source_identity'],
            source_sha256=model['source_sha256'])
        attempt.pop('request_started_at',None)
        model['identity']=hashlib.sha256(('fixture-review-'+model['attempt_identity']).encode()).hexdigest()
        source=json.loads(model['request']['messages'][1]['content'])
        source['bar_ends_at']=new_quant['bar_ends_at']
        source['features']={name:new_quant['features'][name] for name in (
            'last_price_usd','sma_fast_usd','sma_slow_usd','rsi_sma','momentum_fraction',
            'volatility_15m_fraction','volume_ratio')}
        source['features'].update(interval_seconds=900,volatility_annualized=False,
            formula_version=new_quant['features']['formula_version'])
        source['entry_candidate']=new_quant['entry_candidate'];source['exit_candidate']=new_quant['exit_candidate']
        model['request']['messages'][1]['content']=_json(source)
        from paperbot_us.monitor import ObservationArchive
        # A fixture review can be constructed only after its exact new attempt
        # is committed; never use the old attempt identity or duplicate it.
        archive=ObservationArchive(self.f.d.sources.model_archive)
        archive.append(attempt);return archive.append(model)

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
        cursor=self.pending_review_cursor()
        coordinator=self.m.PilotCoordinator(broker=p.n.broker,ledger=p.ledger,book=p.f.book,
            baselines=p.f.baselines,controls=p.d.controls,decisions=p.d.store,
            repair_decisions=None,reconciler=p.n.reconciler,policy=self.policy,authorization=self.approval,
            continuity=lambda:None,sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,
            review_cursor=cursor,
            snapshots=lambda symbols:{},quote_reader=lambda symbols:{
                s:Quote(s,'150','150.1',self.now,self.now) for s in symbols},clock=lambda:self.now)
        # A missing provider quote must stop before reservation/network, while
        # the account observation still completes and explains the veto.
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
            review_cursor=self.review_cursor(),
            limits=p.limits, snapshots=lambda symbols:self.fail('unexpected quote request'),
            clock=lambda:self.now)
        previous = p.f.baselines.replay()
        first_call = len(p.n.calls)
        result = coordinator.tick()
        self.assertEqual(result['status'],'market_closed')
        self.assertEqual(result['reasons'],[])
        self.assertTrue(result['execution_authorized'])
        self.assertFalse(result['execution_enabled'])
        self.assertTrue(result['accounting_ok'])
        self.assertEqual(result['reconciliation_status'],'reconciled')
        self.assertEqual(result['native_group_states'][0]['symbol'],'AAPL')
        self.assertEqual(result['native_group_states'][0]['status'],'protected_out_of_session')
        self.assertEqual(result['native_group_states'][0]['remaining_quantity'],5)
        self.assertEqual(coordinator.account_received_at,p.f.book.snapshot().account.received_at)
        current = p.f.baselines.replay()
        self.assertGreater(current.book_sequence,previous.book_sequence)
        self.assertEqual(current.book_sequence,p.f.book.snapshot().receipt.sequence)
        # Risk history can be ready for the next session even while the live
        # coordinator correctly reports market_closed for this cycle.
        self.assertIsInstance(current.entries_ready,bool)
        self.assertNotIn('native_cleanup_only',current.findings)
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
            review_cursor=self.review_cursor(),
            sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,snapshots=lambda symbols:{},clock=lambda:self.now)
        with patch.object(p.n.broker,'_request',side_effect=lambda *a,**k:calls.append(a)):
            result=coordinator.tick()
        self.assertEqual(calls,[]);self.assertEqual(result['status'],'continuity_unavailable')
        self.assertFalse(result['account_snapshot_current'])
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
                patch.object(p.d.sources.bridge,'review') as evaluate:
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
        review_cursor=self.pending_review_cursor()
        c=self.m.PilotCoordinator(broker=p.n.broker,ledger=p.ledger,book=p.f.book,
            baselines=p.f.baselines,controls=p.d.controls,decisions=p.d.store,repair_decisions=None,
            reconciler=p.n.reconciler,policy=self.policy,authorization=self.approval,continuity=lambda:None,
            sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,snapshots=quotes,
            review_cursor=review_cursor,
            quote_reader=lambda symbols:{s:Quote(s,'150','150.1',self.now,self.now) for s in symbols},
            clock=lambda:self.now)
        result=c.tick()
        self.assertEqual(result['status'],'entry_submitted',result)
        self.assertEqual(len(posts),1);self.assertEqual(posts[0]['order_class'],'oto')
        self.assertIn('stop_loss',posts[0]);self.assertFalse(result['live_authorized'])
        report=c._report('observing_signal',cycle=p.cycle)
        # A changed ledger invalidates the old cycle; use a fresh fixture's
        # proven current cycle to check displayed account arithmetic separately.

    def test_recent_same_symbol_entry_waits_for_two_hour_cooldown(self):
        p=self.f;posts=[];original=p.n.broker._transport
        def transport(method,url,headers,body):
            if method!='POST':return original(method,url,headers,body)
            posts.append(body)
            parent,child=deepcopy(p.n.f.parent),deepcopy(p.n.f.child)
            common=dict(symbol=body['symbol'],qty=body['qty'],filled_qty='0',filled_avg_price=None,
                filled_at=None,created_at=self.now.isoformat(),updated_at=self.now.isoformat(),
                time_in_force=body['time_in_force'])
            parent.update(**common,id='00000000-0000-4000-8000-000000000071',status='new',
                limit_price=body['limit_price'],client_order_id=body['client_order_id'])
            child.update(**common,id='00000000-0000-4000-8000-000000000072',status='held',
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
            review_cursor=self.pending_review_cursor(),
            quote_reader=lambda symbols:{s:Quote(s,'150','150.1',self.now,self.now) for s in symbols},
            clock=lambda:self.now)
        first=c.tick()
        self.assertEqual(first['status'],'entry_submitted',first)
        self.assertEqual(len(posts),1)
        records=p.ledger.all_orders()
        self.assertTrue(self.m.recent_same_symbol_entry(records,symbol='SPY',now=self.now))
        self.assertTrue(self.m.recent_same_symbol_entry(records,symbol='SPY',
            now=self.now+timedelta(minutes=119)))
        self.assertFalse(self.m.recent_same_symbol_entry(records,symbol='SPY',
            now=self.now+timedelta(minutes=120)))
        self.assertFalse(self.m.recent_same_symbol_entry(records,symbol='AAPL',
            now=self.now+timedelta(minutes=1)))

    def test_reconciled_projection_shows_actual_held_shares_and_book_profit(self):
        p=self.f
        c=self.m.PilotCoordinator(broker=p.n.broker,ledger=p.ledger,book=p.f.book,
            baselines=p.f.baselines,controls=p.d.controls,decisions=p.d.store,repair_decisions=None,
            reconciler=p.n.reconciler,policy=self.policy,authorization=self.approval,continuity=lambda:None,
            sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,snapshots=lambda s:{},
            review_cursor=self.review_cursor(),clock=lambda:self.now)
        result=c._report('observing_signal',cycle=p.cycle)
        self.assertTrue(result['accounting_ok']);self.assertEqual(result['cash_usd'],9250)
        self.assertTrue(result['account_snapshot_current'])
        self.assertEqual(result['holdings'][0]['symbol'],'AAPL');self.assertEqual(result['holdings'][0]['quantity'],5)
        self.assertEqual(result['open_orders_count'],1);self.assertEqual(result['profit_usd'],0)
        self.assertEqual(result['open_orders'][0]['symbol'],'AAPL')
        self.assertEqual(result['open_orders'][0]['kind'],'stop')
        self.assertEqual(result['open_orders'][0]['stop_price_usd'],145)
        self.assertEqual(result['max_daily_entries'],5)
        self.assertIsInstance(result['entries_used_today'],int)

    def coordinator(self,snapshots=lambda symbols:{},**inputs):
        p=self.f
        if inputs.get('quote_reader') is None:
            fixture_quotes={q.symbol:q for q in p.quotes}
            inputs['quote_reader']=lambda symbols:{s:fixture_quotes[s] for s in symbols}
        if 'review_cursor' not in inputs:
            inputs['review_cursor']=self.review_cursor()
        return self.m.PilotCoordinator(broker=p.n.broker,ledger=p.ledger,book=p.f.book,
            baselines=p.f.baselines,controls=p.d.controls,decisions=p.d.store,repair_decisions=None,
            reconciler=p.n.reconciler,policy=self.policy,authorization=self.approval,continuity=lambda:None,
            sources=p.d.sources,calendar=p.f.calendar,limits=p.limits,snapshots=snapshots,
            clock=lambda:self.now,**inputs)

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
        with patch.object(p.d.sources.bridge,'review',side_effect=OSError('model missing')) as model:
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

    def test_account_loss_exit_triggers_on_daily_loss_alone_at_the_limit(self):
        p = self.f
        p.n.positions[0].update(current_price='130',market_value='650')
        p.n.account.update(equity='9900')
        coordinator = self.coordinator(quote_reader=lambda symbols: {
            s:Quote(s,'130','130.01',self.now,self.now) for s in symbols})
        with patch('paperbot_us.pilot.NativeCloseGateway.request') as request:
            result = coordinator.tick()
        self.assertEqual(result['status'],'close_requested',result)
        request.assert_called_once()

    def test_account_loss_trigger_fires_on_drawdown_alone(self):
        p=self.f
        self.assertTrue(self.m.account_loss_trigger(day_start_equity_usd=Decimal('10000'),
            high_water_equity_usd=Decimal('10500'),equity=Decimal('9990'),limits=p.limits))
        self.assertFalse(self.m.account_loss_trigger(day_start_equity_usd=Decimal('10000'),
            high_water_equity_usd=Decimal('10090'),equity=Decimal('9990'),limits=p.limits))

    def test_account_loss_exit_uses_bid_liquidation_when_marks_are_below_limit(self):
        p = self.f
        p.n.positions[0].update(current_price='132',market_value='660')
        p.n.account.update(equity='9910')
        coordinator = self.coordinator(quote_reader=lambda symbols: {
            s:Quote(s,'128','128.01',self.now,self.now) for s in symbols})
        with patch('paperbot_us.pilot.NativeCloseGateway.request') as request:
            result = coordinator.tick()
        self.assertEqual(result['status'],'close_requested')
        request.assert_called_once()

    def test_stale_model_review_waits_without_fetching_order_market_inputs(self):
        p = self.f
        proof = p.source.read()
        proof['quant']['record']['bar_ends_at'] = (self.now-timedelta(minutes=18)).timestamp()
        reads = []
        cursor=self.pending_review_cursor()
        coordinator = self.coordinator(snapshots=lambda symbols:reads.append(symbols) or {})
        coordinator.review_cursor=cursor
        with patch.object(p.d.sources.bridge, 'review', return_value=SimpleNamespace(read=lambda:proof)):
            with patch('paperbot_us.pilot.NativePaperGateway.submit') as buy, \
                    patch('paperbot_us.pilot.NativeCloseGateway.request') as close:
                result = coordinator.tick()
        self.assertEqual(result['status'], 'expired')
        self.assertEqual(result['reasons'], ['model_input_stale'])
        self.assertEqual(reads, [])
        buy.assert_not_called()
        close.assert_not_called()

    def test_review_priority_is_stable_within_each_action_class(self):
        from paperbot_us.review_queue import ReviewReference
        p=self.f
        held=p.f.book.snapshot().account.positions[0].symbol
        common=dict(generated_at=self.now.timestamp(),bar_ends_at=self.now.timestamp(),
            input_current_at_review=True)
        buy_early=ReviewReference(1,'1'*64,'buy','MSFT',entry_candidate=True,exit_candidate=False,**common)
        buy_late=ReviewReference(2,'2'*64,'buy','SPY',entry_candidate=True,exit_candidate=False,**common)
        sell_late=ReviewReference(3,'3'*64,'sell',held,entry_candidate=False,exit_candidate=True,**common)
        hold=ReviewReference(4,'4'*64,'hold',held,entry_candidate=False,exit_candidate=False,**common)
        cursor=self.pending_review_cursor()
        c=self.coordinator(review_cursor=cursor)
        self.assertEqual(c._review_priority((buy_early,buy_late,hold)),buy_early)
        self.assertEqual(c._review_priority((buy_early,buy_late,sell_late,hold)),sell_late)

    def test_open_cycle_consumes_safe_reviews_and_reports_the_last_one(self):
        p=self.f;c=self.coordinator(review_cursor=self.review_cursor())
        fake=object()
        outcomes=[dict(status='observing_signal',kwargs=dict(symbol='MSFT',action='wait'),stop=False),
                  dict(status='observing_signal',kwargs=dict(symbol='SPY',action='wait'),stop=False)]
        next_calls=[]
        def next_review(*,opening,cycle):
            next_calls.append((opening,cycle))
            return (fake,fake,fake) if len(next_calls)<=len(outcomes) else (None,None,None)
        with patch.object(c,'_next_review',side_effect=next_review), \
                patch.object(c,'_process_review',side_effect=outcomes) as process:
            result=c._open_reviews(cycle=p.cycle,control=p.d.control)
        self.assertEqual(result['status'],'observing_signal',result)
        self.assertEqual(result['symbol'],'SPY')
        self.assertEqual(process.call_count,2)
        self.assertEqual(len(next_calls),3)
        self.assertFalse(result['execution_enabled'])

    def test_open_cycle_stops_after_one_order_attempt(self):
        p=self.f;c=self.coordinator(review_cursor=self.review_cursor())
        fake=object()
        stop=dict(status='entry_submitted',kwargs=dict(symbol='SPY',action='buy'),
                  stop=True,detach_cycle=True)
        with patch.object(c,'_next_review',return_value=(fake,fake,fake)), \
                patch.object(c,'_process_review',return_value=stop) as process:
            result=c._open_reviews(cycle=p.cycle,control=p.d.control)
        self.assertEqual(result['status'],'entry_submitted',result)
        self.assertEqual(result['action'],'buy')
        self.assertFalse(result['accounting_ok'])
        self.assertEqual(process.call_count,1)

    def test_risk_veto_stops_the_open_cycle_before_the_next_review(self):
        p=self.f;c=self.coordinator(review_cursor=self.review_cursor())
        fake=object()
        stop=dict(status='risk_veto',kwargs=dict(symbol='SPY',reasons=('risk_veto',)),stop=True)
        calls=[]
        def next_review(*,opening,cycle):
            calls.append(1);return fake,fake,fake
        with patch.object(c,'_next_review',side_effect=next_review), \
                patch.object(c,'_process_review',return_value=stop):
            result=c._open_reviews(cycle=p.cycle,control=p.d.control)
        self.assertEqual(result['status'],'risk_veto',result)
        self.assertEqual(result['reasons'],['risk_veto'])
        self.assertEqual(len(calls),1)

    def test_missing_entry_quotes_stop_the_open_cycle(self):
        p=self.f;c=self.coordinator(review_cursor=self.review_cursor())
        fake=object()
        stop=dict(status='inputs_unavailable',kwargs=dict(symbol='SPY'),stop=True)
        with patch.object(c,'_next_review',return_value=(fake,fake,fake)), \
                patch.object(c,'_process_review',return_value=stop):
            result=c._open_reviews(cycle=p.cycle,control=p.d.control)
        self.assertEqual(result['status'],'inputs_unavailable',result)

    def test_expired_reviews_continue_until_the_batch_is_empty(self):
        p=self.f;c=self.coordinator(review_cursor=self.review_cursor())
        fake=object();calls=[]
        def next_review(*,opening,cycle):
            calls.append(1)
            return (fake,fake,fake) if len(calls)<=4 else (None,None,None)
        safe=dict(status='expired',kwargs=dict(symbol='MSFT',reasons=('model_input_stale',)),stop=False)
        with patch.object(c,'_next_review',side_effect=next_review), \
                patch.object(c,'_process_review',return_value=safe) as process:
            result=c._open_reviews(cycle=p.cycle,control=p.d.control)
        self.assertEqual(result['status'],'expired',result)
        self.assertEqual(result['reasons'],['model_input_stale'])
        self.assertEqual(process.call_count,4)
        self.assertEqual(len(calls),4)

    def test_verified_review_uses_the_pinned_source_router(self):
        from paperbot_us.review_queue import ArchivePosition,ReviewReference
        p=self.f
        proof=p.source.read()
        reference=ReviewReference(proof['model']['sequence'],proof['model']['record']['identity'],
            proof['model']['record']['receipt']['action'],proof['quant']['record']['symbol'],
            proof['model']['record']['generated_at'],proof['quant']['record']['bar_ends_at'],
            proof['quant']['record']['entry_candidate'],proof['quant']['record']['exit_candidate'],True)
        class Releases:
            def __init__(self):self.calls=0
            def review(self,*args,**kwargs):
                self.calls+=1
                return SimpleNamespace(read=lambda:proof)
        releases=Releases()
        c=self.coordinator()
        c.sources=SimpleNamespace(review=releases.review,model_archive=p.d.sources.model_archive,
            quant_archive=p.d.sources.quant_archive)
        result=c._verified_review(reference,ArchivePosition(proof['model']['head']['sequence'],
            proof['model']['head']['digest']))
        self.assertEqual(result.read(),proof)
        self.assertEqual(releases.calls,1)

    def test_advance_refuses_a_review_not_selected_from_the_bound_batch(self):
        from paperbot_us.review_queue import ArchivePosition,ReviewBatch,ReviewReference
        cursor=self.pending_review_cursor()
        c=self.coordinator(review_cursor=cursor)
        first=ReviewReference(1,'1'*64,'hold','MSFT',self.now.timestamp(),self.now.timestamp(),
            False,False,True)
        second=ReviewReference(2,'2'*64,'hold','SPY',self.now.timestamp(),self.now.timestamp(),
            False,False,True)
        batch=ReviewBatch(0,ArchivePosition(2,'2'*64),(first,second))
        c.review_observation=dict(cursor_sequence=0,head_sequence=2,
            review_sequence=first.sequence,review_digest=first.identity,backlog=True)
        with self.assertRaises(self.m.PilotError):
            c._advance_review(second,batch)
        self.assertEqual(cursor.cursor_sequence,0)

    def test_protection_sender_not_sent_and_unknown_are_distinct_from_acknowledged(self):
        self.assertEqual(self.m.repair_status(SimpleNamespace(status='not_sent',request_sent=False)),
            'protection_repair_not_sent')
        self.assertEqual(self.m.repair_status(SimpleNamespace(status='submission_unknown',request_sent=True)),
            'protection_repair_unknown')


if __name__=='__main__':unittest.main()
