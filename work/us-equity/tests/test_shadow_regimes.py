import unittest

from paperbot_us.shadow_regimes import HIGHER, LOWER, choose, fit


def sample(volatility, *, base=None, stress=None, disagreement=True):
    value = None if base is None else {'2':base, '10':stress}
    return dict(volatility=volatility, disagreements=disagreement, difference=value)


def day(number, samples, cohorts=4):
    return dict(day=f'2026-11-{number:02}',cohorts=cohorts,
                evidence_sha256=f'{number:064x}',samples=samples)


class ShadowRegimeTests(unittest.TestCase):
    def data(self):
        calibration = [day(10,[sample(.005),sample(.015)]),day(11,[sample(.006),sample(.014)])]
        selection = [day(number,[sample(.008,base=.20,stress=.10),sample(.04,base=.80,stress=-.10)])
                     for number in (12,13,16)]
        return calibration+selection

    def test_calibration_and_selection_are_chronologically_separate(self):
        model = fit(self.data())
        self.assertAlmostEqual(model['cutoff_volatility_fraction'],.01)
        self.assertEqual([row['day'] for row in model['calibration']],['2026-11-10','2026-11-11'])
        self.assertEqual([row['day'] for row in model['selection']],['2026-11-12','2026-11-13','2026-11-16'])
        self.assertEqual(choose(model,.008),(LOWER,'aggressive'))
        self.assertEqual(choose(model,.04),(HIGHER,'reference'))

    def test_a_regime_with_missing_paired_prices_loses_its_training_day(self):
        history = self.data()
        history[-1]['samples'] += [sample(.008)]*3
        model = fit(history)
        self.assertEqual(model['rules'][LOWER]['qualified_days'],2)
        self.assertEqual(choose(model,.008),(LOWER,'reference'))

    def test_fallback_needs_multiple_days_even_with_many_same_day_wins(self):
        history = self.data()[:3]
        history[-1]['samples'] *= 20
        model = fit(history)
        self.assertEqual(model['status'],'awaiting_history')
        self.assertEqual(choose(model,.008),('unclassified','reference'))

    def test_two_policies_agreeing_does_not_create_comparison_support(self):
        history = self.data()
        history[-1]['samples'][0] = sample(.008,base=0,stress=0,disagreement=False)
        model = fit(history)
        self.assertEqual(model['rules'][LOWER]['qualified_days'],2)
        self.assertEqual(choose(model,.008),(LOWER,'reference'))


if __name__ == '__main__':
    unittest.main()
