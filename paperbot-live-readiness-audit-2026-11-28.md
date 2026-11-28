# Paperbot live readiness audit — 2026-11-28

## Decision

**The P0 reconciliation and replay blockers below have been fixed and deployed. The
system is ready for a supervised paper cycle at the 2026-11-30 US open; the
open-market acceptance run itself is still pending because the market is closed.**

### Resolution update — 2026-11-28 16:30 CST

- Deployed `/opt/ai-papertrade/us-pilot/releases/pilot-runtime-batchreviews-20261128`.
- Corrected the pinned-source binding and included the review worker's
  `pinned=True` replay fix.
- Re-read the anchored activity window after broker recovery and account reads.
- Classified a live GTC stop outside regular hours as
  `protected_out_of_session`, not an accounting fault.
- Added incremental ledger-tail verification and the current risk-history epoch.
- Added bounded safe-review batches of four while retaining independent replay,
  quotes, risk checks, and order dispatch for every review.
- Windows and Ubuntu full suites pass 776 tests.
- Current cycle: `market_closed`, `accounting_ok=true`,
  `reconciliation_status=reconciled`, `execution_enabled=false`.
- Public and personal dashboards show equity USD 10,119.69, profit USD 119.69,
  42 TIMB shares, and the 42-share GTC sell stop at USD 17.35.

The P0 and P2 sections below are retained as historical audit evidence. The
remaining P1 design limit is unchanged: 8 daily entries are the execution
policy, while 500/day belongs only to DeepSeek analysis calls.

Observed state at audit time:

- Active paper pilot `pilot-runtime-24a2907b`, config `config-20261128-24a2907b.json`.
- Authorization valid through `2026-12-27T02:14:01Z`; `live_authorized=false` and `formal_strategy_accepted=false`.
- Account: 42 TIMB shares, USD 9,256.17 cash, USD 10,119.69 equity. Matching 42-share GTC sell stop at USD 17.35, status `new`.
- Scanner, shadow, model, observer, follow-up research, order snapshot, and chart snapshot timers are present and firing. The chart snapshot unit recovered after `market_status.py` was restored at 10:41 CST. DeepSeek is reachable and its unauthenticated endpoint returns `401`.
- Full branch suite: 763 tests passed (`paperbot-full-tests-final3.log`).

## Blockers, in priority order

### P0 — Reconciliation does not complete inside its freshness contract

The latest persisted reconciliation is vetoed with:

- `native_protection_out_of_session_exposure`
- `stale_activity_window`
- `stale_reconciliation`

The supervisor currently alternates between `reconciliation_pending` and `worker_unavailable`; the latter occurs after the 110.15-second supervisor bound. Read-only probes took 40.73 seconds before being vetoed and another returned `unavailable` after 45.78 seconds. These are readiness failures, not evidence of missing broker protection.

The mechanism is now specific: `refresh()` takes `now` before all broker reads and passes that old `until` value to `activities()`. In the latest vetoed record, the activity window ended at `03:05:48.99Z`, while the cycle completed at `03:06:24.56Z`, a gap of 35.57 seconds. The prior record had a 37.31-second gap. Reordering the reads without obtaining a new activity end time will not satisfy the 30-second freshness rule.

Broker order GETs also repeat expensive full-history work. Each canonicalization reads all 23,326 timestamp observations and calls `ledger.all_orders()`, which verifies 9,454 ledger events. The TIMB family recovery performs multiple such GETs, so one reconciliation cycle repeatedly pays the full audit cost.

Relevant code:

- `work/us-equity/paperbot_us/native_reconciler.py`
- `work/us-equity/paperbot_us/broker_time_transport.py`
- `work/us-equity/paperbot_us/orders.py`
- `work/us-equity/paperbot_us/pilot_runner.py`

Safe fix sequence:

1. Cache and persist verified ledger and timestamp-journal checkpoints; verify only the new suffix on normal broker GETs.
2. Avoid `all_orders()` on every timestamp conversion; reuse a verified immutable snapshot for the cycle.
3. Obtain a fresh activity window near the end of the cycle, then compare it with the current clock before publishing readiness. Keep the 30-second contract.
4. Run an open-market read-only reconciliation probe and require `reconciled` with no `stale_*`, protection, order, or accounting findings.
5. Only then consider raising the 110-second supervisor bound. A timeout increase alone leaves the stale-activity veto intact.

The latest account snapshot itself was reconciled and protected, but an old successful snapshot must not be used to bypass the current failed gate.

### P1 — Eight daily entries is the running policy

Live `max_daily_entries=8`. The source hard-caps the policy schema at 20. The 500 value belongs to the DeepSeek sidecar: 500 model attempts/day, 60/hour, and at least 60 seconds between attempts. It is not an order-entry budget.

Entry cadence is one closed 15-minute bar. Each symbol has a 120-minute cooldown and the quant analysis budget is 24 symbols. The current strategy therefore cannot produce 150 or 500 entries/day merely by changing a number. A request for that volume needs an explicit strategy and execution-policy redesign, including cadence, cooldown, risk acceptance, and test evidence.

Relevant code:

- `work/us-equity/paperbot_us/execution_policy.py`
- `work/us-equity/paperbot_us/pilot.py`
- `work/us-equity/paperbot_us/model_runner.py`
- `work/us-equity/paperbot_us/shadow.py`

### P2 — Dashboard model parser disagrees with the live model contract

The live `model.json` publishes 500/day, 60/hour. The local dashboard parser still requires 60/day and 20/hour, so it can reject a healthy model publication. This affects monitoring, not execution.

The checkout has concurrent local edits in `work/paperbot/dashboard.py` and `work/paperbot/tests/test_dashboard.py`; this audit did not make or revert them. Update the parser and its tests together to accept the 500/60 contract.

## Verified functions

- Market data: GET-only IEX scanner, 13,198-symbol pool, 100-symbol batches, 15-second batches.
- DeepSeek: bounded current-bar review; it can veto or hold but cannot promote a non-candidate or place orders.
- Independent risk: USD 1,000 per-order/symbol cap, USD 3,500 gross exposure, USD 1,000 cash reserve, USD 50 modeled trade loss, USD 100 daily loss, USD 500 drawdown, 30 bps spread and 30-second quote-age checks.
- Execution: one protected OTO order; unknown submission outcomes are not retried blindly.
- Protection: attached GTC stop; recovery fails closed if the child is missing or held.
- Reconciliation: accounting, position, order, activity, and protection checks exist, but their current hot path defeats the freshness requirement.
- Chart snapshot service: recovered at 10:41 CST after `market_status.py` was restored; recent runs finish successfully. It is supplementary and not required for order execution.

## Monday acceptance evidence

Before allowing entries, require all of the following from a fresh open-market probe:

1. Reconciliation status `reconciled`, with no stale, protection, order, or accounting findings.
2. Broker timestamp and ledger verification complete within the operational budget.
3. TIMB position and its 42-share GTC stop visible in the same cycle.
4. Current account, positions, open orders, and activities agree, and the model publication is current and parseable.
5. Supervisor heartbeat remains healthy without `worker_unavailable`.

If the probe does not pass, keep entries paused. The existing TIMB stop can remain in force; this decision concerns new automated entries.
