"""Select an exploratory shadow policy using earlier matched sessions."""

from math import fsum
from statistics import median

from .data import finite_number


LOWER = 'lower_volatility'
HIGHER = 'higher_volatility'
REGIMES = (LOWER, HIGHER)
METHOD = 'chronological_volatility_selection_v1'
COST_TIERS = ('2', '10')
CALIBRATION_DAYS = 2
MIN_SELECTION_DAYS = 3
MIN_COHORTS_PER_DAY = 4
MAX_HISTORY_DAYS = 8


def _regime(volatility, cutoff):
    return LOWER if finite_number(volatility) <= cutoff else HIGHER


def choose(model, volatility):
    cutoff = model['cutoff_volatility_fraction']
    if cutoff is None:
        return 'unclassified', 'reference'
    regime = _regime(volatility, finite_number(cutoff))
    policy = model['rules'][regime]['policy']
    if policy not in ('reference', 'aggressive'):
        raise ValueError('invalid_regime_policy')
    return regime, policy


def _daily_differences(day, regime, cutoff):
    differences = [sample['difference'] for sample in day['samples']
                   if sample['disagreements'] and _regime(sample['volatility'],cutoff) == regime]
    priced = [row for row in differences if row is not None]
    if not priced or 5*len(priced) < 4*len(differences):
        return None
    return dict(day=day['day'],priced_disagreements=len(priced),total_disagreements=len(differences),
                mean_difference_usd={tier:fsum(row[tier] for row in priced)/len(priced) for tier in COST_TIERS})


def _rule(days, regime, cutoff):
    values = [outcome for day in days if (outcome := _daily_differences(day,regime,cutoff)) is not None]
    paired = {tier:[row['mean_difference_usd'][tier] for row in values] for tier in COST_TIERS}
    wins = len(values) >= MIN_SELECTION_DAYS and all(
        median(differences) > 0 and fsum(differences) > 0 for differences in paired.values())
    return dict(policy='aggressive' if wins else 'reference',qualified_days=len(values),
                priced_disagreements=sum(row['priced_disagreements'] for row in values),paired_days=values)


def _provenance(days):
    return [dict(day=day['day'],cohorts=day['cohorts'],observations=len(day['samples']),
                 evidence_sha256=day['evidence_sha256']) for day in days]


def fit(days):
    """Fit the volatility split first and select on distinct later sessions."""
    if [day['day'] for day in days] != sorted({day['day'] for day in days}):
        raise ValueError('unordered_regime_history')
    complete = [day for day in days[-MAX_HISTORY_DAYS:]
                if day['cohorts'] >= MIN_COHORTS_PER_DAY and day['samples']]
    calibration, selection = complete[:CALIBRATION_DAYS], complete[CALIBRATION_DAYS:]
    if len(calibration) < CALIBRATION_DAYS or len(selection) < MIN_SELECTION_DAYS:
        return dict(method=METHOD,status='awaiting_history',
                    cutoff_volatility_fraction=None,calibration=_provenance(calibration),
                    selection=_provenance(selection),rules={})
    cutoff = median(median(sample['volatility'] for sample in day['samples']) for day in calibration)
    return dict(method=METHOD,status='ready',
                cutoff_volatility_fraction=cutoff,calibration=_provenance(calibration),
                selection=_provenance(selection),rules={regime:_rule(selection,regime,cutoff) for regime in REGIMES})
