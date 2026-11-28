# Paperbot Runtime Status

Last verified: 2026-11-28 Asia/Shanghai

## Active deployment

| Component | Release or fixed source |
|---|---|
| Pilot runtime | `/opt/ai-papertrade/us-pilot/releases/pilot-runtime-batchreviews-20261128` |
| Dashboard runtime | `/opt/ai-papertrade/us-dashboard/releases/dashboard-20261128-protected-offsession` |
| Shadow and model runtime | `/opt/ai-papertrade/us-monitor/releases/pinned-source-192dd63` |
| Pinned source | `/opt/ai-papertrade/us-monitor/releases/pinned-source-192dd63` |
| DeepSeek pinned-source binding | `/opt/ai-papertrade/us-monitor/pinned-source-192dd63.json` |
| DeepSeek service timeout | 90 seconds |
| Pilot configuration | `/opt/ai-papertrade/us-pilot/config-20261128-24a2907b.json` |
| Pilot config SHA256 | `388972cd0ae1ef6741e3f77479570fbcca6348451c9ab50879295ff8024d988a` |
| Public status | `http://47.119.129.255/us` |
| Public API | `http://47.119.129.255/api/us/status` |

The pilot source includes replay routing, reconciliation freshness, protected
off-session stops, incremental ledger verification, the current risk-history
fingerprint, and bounded safe-review batches. The runtime archive SHA256 is
`c4ed470910368c140ed504ee752dd2611dcd81fce6b817d2e4074bbf59af769d`.
The pinned source manifest SHA256 is
`f94c295b54bf5d13239b5d89ced1004db01935d2fe8d264d46f48629db60198d`.

## Verified state

- Mode is paper only, with USD 10,000 virtual capital.
- The pilot is active with no restarts and no failed systemd units.
- Shadow, DeepSeek model, scanner, account observer, follow-up research,
  public dashboard, personal dashboard, and personal quote services are active.
- DeepSeek limits are 500 attempts per day and 60 per hour.
- Existing quant and model records replay under the pinned source, including
  the latest reviewed candidate.
- All 288 distinct symbols in the latest 300 successful quant decisions replay
  under the DeepSeek service's pinned source; zero replay failures.
- The latest four live DeepSeek reviews replay 4/4 through the production
  router. A cursor simulation consumes all four and converges the cursor from
  1630 to the current model head 1634 without skipping.
- Holdings, analysis symbols, and DeepSeek decisions now include a short
  Chinese company or ETF description. Known symbols use curated descriptions;
  unknown symbols are labelled `中文简介暂未收录` rather than guessed.
- Windows and Ubuntu full suites each pass 778 tests.
- A read-only open-evidence timer runs at 22:35 and 23:05 on the first
  session and near the close. It publishes
  `/opt/ai-papertrade/paperbot/runtime/us/open-evidence.json` without account
  identifiers, credentials, or order authority.
- A pilot cycle consumes at most four verified reviews, continuing only through
  safe outcomes such as hold, stale input, cooldown, and duplicates. Any order
  attempt, veto, missing quote, or operator-control change stops the batch.
- The legacy R2 receipts, feature-pipeline, and outcomes timers are temporarily
  stopped because that collection window is closed; the successor timers remain
  scheduled.
- The public API exposes no account identifiers, order identifiers, API keys,
  secrets, tokens, or passwords.
- The public API explicitly reports `live_authorized=false`.

At the last account check:

- Cash: USD 9,256.17
- Equity: USD 10,119.69
- Position: TIMB, 42 shares, average cost USD 17.71
- Protective order: TIMB sell stop, 42 shares, USD 17.35, GTC, status `new`
- Unrealized result shown from the verified snapshot: USD 119.70

The protective stop remains pending until the market reaches its trigger. A
long-lived pending GTC stop is expected while the reference price is above
USD 17.35.

The public page and API expose this position, the protective order, and the
latest three DeepSeek reviews. An independent observer refreshes the account
every 30 seconds. The page may validate the pilot's last verified holdings with
a newer reconciled observer snapshot only when the holdings and financial
values match exactly; stale or unreconciled observations remain fail-closed.

## Market-session behavior

The market is closed at the time of this status. The pilot reports
`market_closed`, `accounting_ok=true`, `reconciliation_status=reconciled`, and
`execution_enabled=false`. The live GTC stop is classified as
`protected_out_of_session`.
The next regular US session begins at approximately 2026-11-30 22:30
Asia/Shanghai.

Opening the market does not guarantee an order. The scanner must produce a
fresh candidate, the model must review it, the independent risk engine must
approve it, quotes must remain current, and the account must reconcile. Every
approved entry uses a simulated broker OTO order with an attached protective
sell stop.

## Rollback

The preceding verified runtime is
`/opt/ai-papertrade/us-pilot/releases/pilot-runtime-iocache-20261128`. The
current highest-priority systemd drop-in is
`/etc/systemd/system/paperbot-us-pilot.service.d/zzzzzzzzzzzz-batchreviews-20261128.conf`.
Configuration and pinned-source backups with the `.pre-reviewfix` suffix remain
on the server.

To roll back, change the highest-priority `WorkingDirectory`, `ExecStart`, and
configuration drop-in for `paperbot-us-pilot.service`, then run:

```bash
systemctl daemon-reload
systemctl restart paperbot-us-pilot.service
```

Do not replace or initialize the account, risk, order, or decision databases.
They contain the authoritative replayable history.
