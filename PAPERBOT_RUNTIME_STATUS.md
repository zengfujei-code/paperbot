# Paperbot Runtime Status

Last verified: 2026-11-28 Asia/Shanghai

## Active deployment

| Component | Release or fixed source |
|---|---|
| Pilot runtime | `/opt/ai-papertrade/us-pilot/releases/pilot-runtime-ab282cd` |
| Shadow, model, and pilot runtime | `/opt/ai-papertrade/us-pilot/releases/pilot-runtime-ab282cd` |
| Pinned source | `/opt/ai-papertrade/us-monitor/releases/pinned-source-192dd63` |
| Pilot configuration | `/opt/ai-papertrade/us-pilot/config-20261128-aligned-192dd63.json` |
| Pilot config SHA256 | `d7ba51b21eadee01188b4533221a0c4088c99136f914a89db91491a9be49c0a1` |
| Public status | `http://47.119.129.255/us` |
| Public API | `http://47.119.129.255/api/us/status` |

The runtime source commit is `ab282cd`, and the status document is commit
`5791d96`. The pilot archive SHA256 is
`3c9f901adccfcb34a78c4f0eac22fc6f3c8e6ef426ddf6627912c6f3ab05ff9b`.
The pinned source manifest SHA256 is
`bdaa08e940b8c12e6023b9658f4e14d3f89216de114ed5c4dbbeb56b09000700`.

## Verified state

- Mode is paper only, with USD 10,000 virtual capital.
- The pilot is active with no restarts and no failed systemd units.
- Shadow, DeepSeek model, scanner, account observer, follow-up research,
  public dashboard, personal dashboard, and personal quote services are active.
- DeepSeek limits are 500 attempts per day and 60 per hour.
- Existing quant and model records replay under the pinned source.
- Windows and Linux full test suites pass 757 tests.
- The public API exposes no account identifiers, order identifiers, API keys,
  secrets, tokens, or passwords.

At the last account check:

- Cash: USD 9,256.17
- Equity: USD 10,119.69
- Position: TIMB, 42 shares, average cost USD 17.71
- Protective order: TIMB sell stop, 42 shares, USD 17.35, GTC, status `new`
- Unrealized result shown from the verified snapshot: USD 119.70

The protective stop remains pending until the market reaches its trigger. A
long-lived pending GTC stop is expected while the reference price is above
USD 17.35.

## Market-session behavior

The market is closed at the time of this status. The pilot correctly reports
`reconciliation_pending` with reason
`native_protection_out_of_session_exposure`; `execution_enabled` is false.
The next regular US session begins at approximately 2026-11-30 22:30
Asia/Shanghai.

Opening the market does not guarantee an order. The scanner must produce a
fresh candidate, the model must review it, the independent risk engine must
approve it, quotes must remain current, and the account must reconcile. Every
approved entry uses a simulated broker OTO order with an attached protective
sell stop.

## Rollback

The preceding known-good pilot runtime is
`/opt/ai-papertrade/us-pilot/releases/pilot-runtime-192dd63`. The preceding
systemd backup recorded on the server is
`/root/paperbot-pilot-backup-20261128T*` where available.

To roll back, change the highest-priority `WorkingDirectory`, `ExecStart`, and
configuration drop-in for `paperbot-us-pilot.service`, then run:

```bash
systemctl daemon-reload
systemctl restart paperbot-us-pilot.service
```

Do not replace or initialize the account, risk, order, or decision databases.
They contain the authoritative replayable history.
