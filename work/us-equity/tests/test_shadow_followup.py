from datetime import timedelta
from pathlib import Path
import unittest

import test_shadow
from paperbot_us.data import Bar
from paperbot_us.shadow_followup import MARK_INTERVAL, read_sealed, run_once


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

    def test_frozen_cohort_uses_a_later_closed_bar_and_publishes_once(self):
        record = self.run_study()
        self.assertEqual(self.requests, [])
        self.assertEqual(record['pending_cohorts'], 1)
        plan = read_sealed(self.records('plan')[0])['content']
        self.assertEqual([r['symbol'] for r in plan['trials']], ['ZED'])
        self.assertGreater(plan['target_at'], self.now.timestamp())
        self.now = self.now.fromtimestamp(plan['target_at'], tz=self.now.tzinfo) + MARK_INTERVAL + timedelta(seconds=20)
        finished = self.run_study()
        self.assertEqual(finished['priced_trials'], 1)
        self.assertFalse(finished['execution_enabled'])
        self.assertEqual(len(self.requests), 1)
        self.assertEqual(self.requests[0][2] - self.requests[0][1], MARK_INTERVAL)
        settled = read_sealed(self.records('result')[0])['content']['trials'][0]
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


if __name__ == '__main__':
    unittest.main()
