from datetime import datetime,timedelta,timezone
import importlib
import json
import os
from pathlib import Path
import tempfile
import unittest
import sqlite3
from contextlib import closing
from unittest.mock import patch
from paperbot_us.alpaca import Asset,UniverseSnapshot
from paperbot_us.data import Bar,Calendar,Session,Snapshot
from paperbot_us.audit import ScanArchive,make_scan_record
from paperbot_us.scanner import ScanPolicy


class ShadowTests(unittest.TestCase):
    def setUp(self):
        self.m=importlib.import_module('paperbot_us.shadow')
        self.now=datetime(2026,10,23,19,tzinfo=timezone.utc)
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);self.root=Path(self.temp.name)
        self.calendar=Calendar([Session.from_alpaca(dict(date='2026-10-23',open='09:30',close='16:00'))],start='2026-10-23',end='2026-10-23')
        universe=UniverseSnapshot(tuple(Asset(s,s,'NASDAQ',True) for s in ('AAPL','MSFT','SPY')),self.now,0)
        snapshots={a.symbol:Snapshot(a.symbol,100,self.now,99.99,100.01,10,10,self.now,100000,self.now.date(),self.now) for a in universe.assets}
        self.scan=ScanArchive(self.root/'scans.sqlite')
        record=make_scan_record(universe=universe,snapshots=snapshots,calendar=self.calendar,as_of=self.now,policy=ScanPolicy())
        self.scan.append(record,full_universe=universe)
        owner=self
        class Client:
            calls=0
            def calendar(self,*args): return owner.calendar
            def bars(self,symbols,*,start,end):
                self.calls+=1;return {s:owner.bars(s) for s in symbols}
        self.client=Client()

    def bars(self,symbol):
        start=self.calendar.sessions[self.now.date()].opens
        count=int((self.now-start).total_seconds()//900)
        return [Bar(symbol,start+timedelta(minutes=15*i),self.now,100,105,95,
            100+i*.1+(-.25 if i%3==0 else 0),200 if i==count-1 else 100) for i in range(count)]

    def run_once(self,**inputs):
        return self.m.analyze_once(client=self.client,scan_archive=self.scan.path,
            archive=self.root/'decisions.sqlite',publish=self.root/'analysis.json',clock=lambda:self.now,**inputs)

    def positions_snapshot(self,symbol,age=0):
        path=self.root/'positions.json'
        path.write_text(json.dumps(dict(schema=1,mode='paper',phase='experimental_pilot',
            generated_at=self.now.timestamp()-age,live_authorized=False,formal_strategy_accepted=False,
            accounting_ok=True,positions_count=1,holdings=[dict(symbol=symbol,quantity=42)])),encoding='utf-8')
        return path

    def append_scan(self, symbols, *, quote=True):
        universe = UniverseSnapshot(tuple(Asset(s,s,'NASDAQ',True) for s in symbols),self.now,0)
        snapshots = {s:Snapshot(s,100,self.now,99.99,100.01,10,10,self.now,100000,
                                self.now.date(),self.now) for s in symbols} if quote else {}
        record = make_scan_record(universe=universe,snapshots=snapshots,calendar=self.calendar,
                                  as_of=self.now,policy=ScanPolicy())
        self.scan.append(record,full_universe=universe)
        return record['run_id']

    def test_held_symbol_is_analyzed_even_when_absent_from_scan_candidates(self):
        result=self.run_once(positions_snapshot=self.positions_snapshot('TIMB'))
        self.assertEqual([row['symbol'] for row in result['decisions']],['TIMB','AAPL','MSFT','SPY'])
        self.assertEqual(result['decisions'][0]['reason'],'rules_evaluated')
        with closing(sqlite3.connect(self.root/'decisions.sqlite')) as db:
            rows=[json.loads(raw) for (raw,) in db.execute('SELECT payload FROM observations')]
        held=next(row for row in rows if row.get('symbol')=='TIMB' and row['kind']=='decision')
        self.assertEqual(held['scan_run_id'],self.m._identity('held-analysis-v1','TIMB'))

    def test_held_symbols_remain_visible_when_scan_selection_is_unavailable(self):
        with patch.object(self.m,'recent_scan_selection',side_effect=ValueError('scan unavailable')):
            result=self.run_once(positions_snapshot=self.positions_snapshot('TIMB'))
        self.assertEqual([row['symbol'] for row in result['decisions']],['TIMB'])
        self.assertEqual(result['status'],'analyzing')

    def test_stale_or_partial_position_snapshot_fails_before_network_analysis(self):
        result=self.run_once(positions_snapshot=self.positions_snapshot('TIMB',age=1021))
        self.assertEqual(result['status'],'unavailable')
        self.assertEqual(result['decisions'],[])
        self.assertEqual(self.client.calls,0)

    def test_recent_batches_are_combined_with_a_limit_and_per_symbol_provenance(self):
        self.now += timedelta(seconds=25)
        new_batch = self.append_scan(tuple('T'+letter for letter in 'ABCDEFGHIJKL'))
        result = self.run_once()
        symbols = {row['symbol'] for row in result['decisions']}
        self.assertEqual(len(symbols), 12)
        self.assertTrue({'AAPL','MSFT','SPY','TA'} <= symbols)
        with closing(sqlite3.connect(self.root/'decisions.sqlite')) as db:
            rows = [json.loads(raw) for (raw,) in db.execute('SELECT payload FROM observations')]
        sources = {row['symbol']:row['scan_run_id'] for row in rows if row['kind']=='decision'}
        self.assertEqual(sources['TA'], new_batch)
        self.assertNotEqual(sources['AAPL'], new_batch)

    def test_aggressive_research_uses_the_wider_bound_and_replays_the_policy(self):
        self.now += timedelta(seconds=25)
        self.append_scan(tuple('T'+letter for letter in 'ABCDEFGHIJKLMNOPQRSTUVWX'))
        path = self.root/'challenger.sqlite'
        result = self.m.analyze_once(client=self.client,scan_archive=self.scan.path,archive=path,
            publish=self.root/'challenger.json',clock=lambda:self.now,aggressive_research=True)
        self.assertEqual(len(result['decisions']), 24)
        self.assertFalse(result['execution_enabled'])
        with closing(sqlite3.connect(path)) as db:
            records = [json.loads(raw) for raw, in db.execute('SELECT payload FROM observations')]
        decisions = [record for record in records if record['kind']=='decision']
        self.assertEqual(len(decisions), 24)
        for decision in decisions:
            self.assertEqual(decision['policy']['min_volume_ratio'],.9)
            self.assertEqual(decision['policy']['entry_rsi_min'],40)
            self.assertEqual(decision['policy']['entry_rsi_max'],80)
            self.assertEqual(self.m.replay_decision(decision)['final_action'],'hold')

    def test_exact_frozen_breadth_source_replays_but_unknown_source_is_refused(self):
        self.run_once()
        with closing(sqlite3.connect(self.root/'decisions.sqlite')) as db:
            decision = next(json.loads(raw) for raw, in db.execute(
                'SELECT payload FROM observations') if json.loads(raw)['kind']=='decision')
        frozen=dict(decision)
        frozen['code_sha256']='23dedf526a8231b047e63dbadd250c074ab2bbc6032b4288839ff281831f2f66'
        self.assertEqual(self.m.replay_decision(frozen)['final_action'],'hold')
        unknown=dict(frozen)
        unknown['code_sha256']='f'*64
        with self.assertRaises(ValueError):
            self.m.replay_decision(unknown)

    def test_pilot_role_shares_the_frozen_shadow_identity_only_with_the_explicit_marker(self):
        ordinary=self.m._version()
        with patch.dict(os.environ,{'PAPERBOT_PILOT_RUNTIME':'1'}):
            pilot=self.m._version()
        self.assertNotEqual(ordinary,pilot)
        with patch.dict(os.environ,{'PAPERBOT_PILOT_RUNTIME':'yes'}):
            self.assertEqual(self.m._version(),ordinary)

    def test_a_newer_rejected_symbol_does_not_reenter_from_an_older_scan(self):
        self.now += timedelta(seconds=25)
        self.append_scan(('AAPL',), quote=False)
        result = self.run_once()
        self.assertEqual({row['symbol'] for row in result['decisions']}, {'MSFT','SPY'})

    def prepare_prior_session_bars(self):
        prior = Session.from_alpaca(dict(date='2026-10-22',open='09:30',close='16:00'))
        current = self.calendar.sessions[self.now.date()]
        self.calendar = Calendar([prior,current],start='2026-10-22',end='2026-10-23')
        self.now = current.opens + timedelta(minutes=16)
        self.scan = ScanArchive(self.root/'morning-scans.sqlite')
        self.append_scan(('AAPL',))
        bars = [Bar('AAPL',prior.closes-timedelta(minutes=15*i),self.now,100,100,100,100,100)
                for i in range(20,0,-1)]
        premarket = Bar('AAPL',current.opens-timedelta(minutes=15),self.now,200,200,200,200,100)
        first = Bar('AAPL',current.opens,self.now,50,51,50,51,200)

        def fetch(symbols, *, start, end):
            self.assertEqual(symbols,['AAPL'])
            self.assertEqual(end,self.now)
            return {'AAPL':[bar for bar in bars+[premarket,first] if bar.starts>=start]}

        self.client.bars = fetch

    def test_prior_session_warmup_replays_first_current_bar_and_excludes_extended_hours(self):
        from paperbot_us.llm import request_for, validate_request

        self.prepare_prior_session_bars()
        self.assertEqual(self.run_once()['decisions'][0]['reason'],'insufficient_bars')
        path = self.root/'warmed.sqlite'
        result = self.m.analyze_once(client=self.client,scan_archive=self.scan.path,archive=path,
                                    publish=self.root/'warmed.json',clock=lambda:self.now,prior_sessions=True)
        self.assertFalse(result['execution_enabled'])
        self.assertEqual(result['decisions'][0]['reason'],'rules_evaluated')
        with closing(sqlite3.connect(path)) as db:
            row = json.loads(db.execute('SELECT payload FROM observations ORDER BY seq DESC LIMIT 1').fetchone()[0])
        self.assertEqual(len(row['input_bars']),21)
        self.assertTrue(all(value['open']!=200 for value in row['input_bars']))
        self.assertEqual(self.m.replay_decision(row)['features'],row['features'])
        request = request_for(row,historical=False)
        validate_request(request)
        self.assertEqual(json.loads(request['messages'][1]['content'])['features']['formula_version'],
                         'regular-session-window-v1')

    def test_real_indicators_are_journalled_and_never_misrepresented_as_model_or_orders(self):
        result=self.run_once();self.assertEqual(result['status'],'analyzing')
        self.assertFalse(result['execution_enabled']);self.assertEqual(result['model_status'],'not_configured')
        self.assertEqual(len(result['decisions']),3)
        for d in result['decisions']:
            self.assertEqual(d['final_action'],'hold');self.assertIn('execution_not_enabled',d['vetoes'])
            self.assertTrue(d['features']['sma_fast_usd']>0);self.assertNotIn('confidence',d)
        self.assertGreater(self.m.ObservationArchive(self.root/'decisions.sqlite').verify()['records'],0)
        self.assertEqual(json.loads((self.root/'analysis.json').read_text()),result)

    def test_repeated_bar_is_deduplicated_and_preserves_first_decision_time(self):
        first=self.run_once();calls=self.client.calls;self.now+=timedelta(seconds=10)
        second=self.run_once();self.assertEqual(self.client.calls,calls)
        self.assertEqual(first['decisions'],second['decisions'])
        self.assertEqual(first['analysis_started_at'],second['analysis_started_at'])

    def test_successful_decision_can_replay_and_modified_features_are_rejected(self):
        self.run_once()
        with closing(sqlite3.connect(self.root/'decisions.sqlite')) as db:
            rows=[json.loads(row[0]) for row in db.execute('SELECT payload FROM observations')]
        decision=next(r for r in rows if r['kind']=='decision')
        self.assertEqual(self.m.replay_decision(decision)['final_action'],'hold')
        decision['features']['rsi_sma']=0
        with self.assertRaisesRegex(ValueError,'mismatch'): self.m.replay_decision(decision)

    def test_data_failure_does_not_create_a_buy_and_audit_failure_clears_decisions(self):
        self.client.bars=lambda *a,**k:(_ for _ in ()).throw(OSError('PRIVATE_FAILURE'))
        value=self.run_once();self.assertTrue(all(d['final_action']=='hold' for d in value['decisions']))
        self.assertNotIn('PRIVATE',json.dumps(value))
        with patch.object(self.m.ObservationArchive,'append',side_effect=OSError('PRIVATE_DISK')):
            value=self.m.analyze_once(client=self.client,scan_archive=self.scan.path,archive=self.root/'new.sqlite',
                publish=self.root/'analysis.json',clock=lambda:self.now)
        self.assertEqual(value['status'],'unavailable');self.assertEqual(value['decisions'],[])

    def test_expired_scan_and_market_close_do_not_fetch_bars(self):
        self.now+=timedelta(seconds=181)
        self.assertEqual(self.run_once()['status'],'unavailable');self.assertEqual(self.client.calls,0)
        self.now=self.now.replace(hour=20)
        self.assertEqual(self.run_once()['status'],'market_closed');self.assertEqual(self.client.calls,0)

    def test_transient_data_failure_can_retry_next_minute_without_rewriting_old_decisions(self):
        real=self.client.bars
        self.client.bars=lambda *a,**k:(_ for _ in ()).throw(OSError('offline'))
        first=self.run_once();self.assertTrue(all(d['reason']=='input_unavailable' for d in first['decisions']))
        self.client.bars=real;self.now+=timedelta(seconds=61)
        second=self.run_once();self.assertTrue(all(d['reason']=='rules_evaluated' for d in second['decisions']))
        self.assertNotEqual(first['decisions'][0]['identity'],second['decisions'][0]['identity'])

    def test_incomplete_or_gapped_series_is_explained_as_warmup_or_bad_data(self):
        original=self.bars
        self.bars=lambda symbol:original(symbol)[-5:]
        result=self.run_once();self.assertTrue(all(d['reason']=='insufficient_bars' for d in result['decisions']))
        self.bars=lambda symbol:original(symbol)[:10]+original(symbol)[11:]
        # New bar identity permits a genuinely new decision, rather than rewriting history.
        self.now+=timedelta(minutes=15)
        universe=UniverseSnapshot((Asset('AAPL','AAPL','NASDAQ',True),),self.now,0)
        snapshot=Snapshot('AAPL',100,self.now,99.99,100.01,10,10,self.now,100000,self.now.date(),self.now)
        self.scan.append(make_scan_record(universe=universe,snapshots={'AAPL':snapshot},calendar=self.calendar,
                         as_of=self.now,policy=ScanPolicy()),full_universe=universe)
        value=self.run_once();self.assertEqual(len(value['decisions']),1)
        self.assertEqual(value['decisions'][0]['reason'],'invalid_or_stale_bars')


if __name__=='__main__': unittest.main()
