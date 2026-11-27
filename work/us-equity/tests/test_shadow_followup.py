from datetime import timedelta
from pathlib import Path
import unittest

import test_shadow
from paperbot_us.data import Bar, Session
from paperbot_us.shadow_followup import (
    MARK_INTERVAL, METHOD, SETTINGS, _at, _mark, _price_payload, _quantity, _seal, _session, _session_fit,
    _training_day, read_sealed, run_once,
)


class ShadowFollowupTests(unittest.TestCase):
    def setUp(self):
        fixture = test_shadow.ShadowTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.now = fixture.now + timedelta(seconds=25)
        fixture.now = self.now
        fixture.append_scan(('ZED',))
        self.source = fixture.root / 'source.sqlite'
        self.analysis = fixture.root / 'analysis.json'
        result = fixture.m.analyze_once(client=fixture.client, scan_archive=fixture.scan.path,
            archive=self.source, publish=self.analysis, clock=lambda: self.now, aggressive_research=True)
        self.assertTrue(any(row['symbol'] == 'ZED' and row['reason'] == 'rules_evaluated'
                            for row in result['decisions']))
        self.state = fixture.root / 'followup'
        self.state.mkdir()
        self.requests = []

    def bars(self, symbols, *, start, end):
        self.requests.append((tuple(symbols), start, end))
        return {symbol: [Bar(symbol, start, self.now, 100, 103, 99, 102, 10000)] for symbol in symbols}

    def run_study(self, clock=None):
        return run_once(client=self, source=self.source, analysis=self.analysis, directory=self.state,
                        clock=clock or (lambda: self.now))

    def records(self, suffix):
        return sorted(self.state.glob(f'*/*.{suffix}.json'))

    def seed_matched_training_days(self):
        for calendar_day in (16,19,20,21,22):
            session = Session.from_alpaca(dict(date=f'2026-10-{calendar_day:02}',open='09:30',close='16:00'))
            fitted = _session_fit(self.state,session)
            directory = self.state/session.day.isoformat()
            for index in range(2,6):
                target = session.opens + index*MARK_INTERVAL
                announced = target-timedelta(minutes=1)
                trial = dict(symbol='ZED',source_identity='fixture',source_sha256='a'*64,
                    signal_at=announced.timestamp(),signal_anchor_ends_at=(target-MARK_INTERVAL).isoformat(),
                    signal_anchor_close_usd=100,signal_anchor_volume_shares=10000,quantity=_quantity(100,10000),
                    volatility_15m_fraction=.02,regime='unclassified',regime_policy='reference',
                    reference=False,aggressive=True)
                plan = dict(schema=2,method=METHOD,settings=SETTINGS,source_audit_sha256='a'*64,
                    regime_fit_sha256=fitted['sha256'],planned_at=announced.timestamp(),target_at=target.timestamp(),
                    session_day=session.day.isoformat(),opens=session.opens.isoformat(),
                    closes=session.closes.isoformat(),trials=[trial])
                stem = str(int(target.timestamp()))
                saved = _seal(directory/(stem+'.plan.json'),plan)
                receipt = _seal(directory/(stem+'.receipt.json'),dict(plan_sha256=saved['sha256'],
                    commit_observed_at=announced.timestamp()))
                end = target+MARK_INTERVAL
                bar = Bar('ZED',target,end,100,103,99,102,10000)
                result = _seal(directory/(stem+'.result.json'),dict(plan_sha256=saved['sha256'],
                    confirmation_sha256=receipt['sha256'],session_day=plan['session_day'],settled_at=end.timestamp(),
                    price_bars=[_price_payload(bar)],trials=[_mark(plan,trial,bar)]))
                _seal(directory/(stem+'.result-observed.json'),dict(result_sha256=result['sha256'],
                    committed_at=(end+timedelta(seconds=1)).timestamp()))

    def test_frozen_cohort_uses_a_later_closed_bar_and_publishes_once(self):
        record = self.run_study()
        self.assertEqual(self.requests, [])
        self.assertEqual(record['pending_cohorts'], 1)
        plan = read_sealed(self.records('plan')[0])['content']
        self.assertEqual([r['symbol'] for r in plan['trials']], ['ZED'])
        self.assertEqual(plan['schema'], 2)
        fit = read_sealed(self.records('plan')[0].parent / 'regime-fit.json')
        self.assertEqual(plan['regime_fit_sha256'],fit['sha256'])
        self.assertEqual(fit['content']['model']['status'],'awaiting_history')
        self.assertEqual(plan['trials'][0]['regime_policy'],'reference')
        self.assertGreater(plan['target_at'], self.now.timestamp())
        self.now = self.now.fromtimestamp(plan['target_at'], tz=self.now.tzinfo) + MARK_INTERVAL + timedelta(seconds=20)
        finished = self.run_study()
        self.assertEqual(finished['priced_trials'], 1)
        self.assertFalse(finished['execution_enabled'])
        self.assertEqual(len(self.requests), 1)
        self.assertEqual(self.requests[0][2] - self.requests[0][1], MARK_INTERVAL)
        settled = read_sealed(self.records('result')[0])['content']['trials'][0]
        self.assertEqual(settled['state_conditioned'],settled['reference'])
        self.assertEqual(finished['regime_selection']['scored_trials'],1)
        shares = settled['shares']
        for scenario, slip in (('2', .0002), ('10', .001)):
            cost = (202*slip+.01)*shares
            self.assertAlmostEqual(settled['scenarios'][scenario]['cost_usd'], cost)
            self.assertAlmostEqual(settled['scenarios'][scenario]['net_pnl_usd'], 2*shares-cost)
        receipt = self.records('result')[0].read_bytes()
        self.run_study()
        self.assertEqual(len(self.requests), 1)
        self.assertEqual(self.records('result')[0].read_bytes(), receipt)

    def test_late_price_is_marked_missing_without_requesting_history(self):
        self.run_study()
        plan = read_sealed(self.records('plan')[0])['content']
        self.now = self.now.fromtimestamp(plan['target_at'], tz=self.now.tzinfo) + MARK_INTERVAL + timedelta(minutes=8)
        report = self.run_study()
        self.assertEqual(self.requests, [])
        self.assertEqual(report['priced_trials'], 0)
        self.assertEqual(report['missing_trials'], 1)

    def test_unconfirmed_plan_cannot_become_a_hindsight_entry(self):
        self.run_study()
        plan = read_sealed(self.records('plan')[0])['content']
        self.records('receipt')[0].unlink()
        self.now = self.now.fromtimestamp(plan['target_at'], tz=self.now.tzinfo) + MARK_INTERVAL
        report = self.run_study()
        self.assertEqual(report['missing_trials'], 1)
        self.assertEqual(self.requests, [])
        result = read_sealed(self.records('result')[0])['content']
        self.assertIsNone(result['confirmation_sha256'])

    def test_invalid_fresh_source_allows_mature_registered_work_to_finish(self):
        self.run_study()
        plan = read_sealed(self.records('plan')[0])['content']
        self.analysis.write_text('{}',encoding='utf-8')
        self.now = self.now.fromtimestamp(plan['target_at'], tz=self.now.tzinfo) + MARK_INTERVAL
        report = self.run_study()
        self.assertEqual(report['priced_trials'], 1)
        self.assertFalse(report['source_ready'])

    def test_tampered_plan_does_not_generate_a_result(self):
        self.run_study()
        plan = self.records('plan')[0]
        plan.write_bytes(plan.read_bytes().replace(b'ZED', b'BAD'))
        with self.assertRaises(ValueError):
            self.run_study()
        self.assertEqual(self.requests, [])
        self.assertEqual(self.records('result'), [])

    def test_an_old_schema_one_plan_still_settles_without_adaptive_outcomes(self):
        self.run_study()
        path = self.records('plan')[0]
        plan = read_sealed(path)['content']
        plan['schema'] = 1
        del plan['regime_fit_sha256']
        for trial in plan['trials']:
            for key in ('volatility_15m_fraction','regime','regime_policy'):
                del trial[key]
        updated = _seal(path,plan)
        receipt_path = self.records('receipt')[0]
        receipt = read_sealed(receipt_path)['content']
        _seal(receipt_path,dict(receipt,plan_sha256=updated['sha256']))
        self.now = _at(plan['target_at']) + MARK_INTERVAL
        report = self.run_study()
        self.assertEqual(report['priced_trials'],1)
        self.assertEqual(report['regime_selection']['scored_trials'],0)

    def test_prior_day_training_requires_a_terminal_record_observed_before_the_new_open(self):
        self.run_study()
        path = self.records('plan')[0]
        plan = read_sealed(path)['content']
        now_after_close = _session(plan).closes + timedelta(hours=1)
        self.now = _at(plan['target_at']) + MARK_INTERVAL
        self.run_study()
        result_path = self.records('result')[0]
        result = read_sealed(result_path)
        day = _training_day(path.parent,now_after_close)
        self.assertEqual(day['day'],plan['session_day'])
        self.assertEqual(day['cohorts'],1)
        observation = self.records('result-observed')[0]
        _seal(observation,dict(result_sha256=result['sha256'],
                               committed_at=(now_after_close+timedelta(seconds=1)).timestamp()))
        self.assertIsNone(_training_day(path.parent,now_after_close))

    def test_the_daily_fit_selects_and_freezes_a_policy_using_earlier_matched_days(self):
        self.seed_matched_training_days()
        report = self.run_study()
        day = self.now.date().isoformat()
        self.assertEqual(report['regime_selection']['model_status'],'ready')
        self.assertEqual(report['regime_selection']['rules']['lower_volatility'],'aggressive')
        path, = (self.state/day).glob('*.plan.json')
        plan = read_sealed(path)['content']
        self.assertEqual(plan['trials'][0]['regime_policy'],'aggressive')
        fit_path = path.parent/'regime-fit.json'
        before = fit_path.read_bytes()
        result = read_sealed(fit_path)['content']
        self.assertEqual([row['day'] for row in result['model']['calibration']],['2026-10-16','2026-10-19'])
        self.assertEqual([row['day'] for row in result['model']['selection']],['2026-10-20','2026-10-21','2026-10-22'])
        self.assertEqual(_session_fit(self.state,_session(plan)),read_sealed(fit_path))
        self.assertEqual(fit_path.read_bytes(),before)


if __name__ == '__main__':
    unittest.main()
