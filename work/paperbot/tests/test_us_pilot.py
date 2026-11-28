import json,tempfile,time,unittest
from pathlib import Path


class PilotDashboardTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'pilot.json';self.now=time.time()
        self.value=dict(schema=1,mode='paper',phase='experimental_pilot',capital_usd=10000,
            execution_enabled=True,formal_strategy_accepted=False,live_authorized=False,
            generated_at=self.now-10,status='observing_signal',action='hold',symbol='AAPL',reasons=[],
            accounting_ok=True,cash_usd=9600,equity_usd=10004,profit_usd=4,return_pct=.04,
            positions_count=1,open_orders_count=1,holdings=[dict(symbol='AAPL',quantity=2,
                average_cost_usd=200,reference_price_usd=202,unrealized_usd=4)],recent_trades=[],
            started_at=self.now-100,entries_paused=False,orders_halted=False,account_id='PRIVATE_ACCOUNT')
        self.heartbeat=self.path.with_name('heartbeat.json')
        self.heartbeat.write_text(json.dumps(dict(mode='paper',generated_at=self.now-1)))

    def read(self):
        from dashboard import read_us_pilot
        self.path.write_text(json.dumps(self.value));return read_us_pilot(self.path,now=self.now)

    def test_actual_pilot_pnl_holdings_and_status_are_public_without_account_id(self):
        r=self.read();self.assertTrue(r['accounting_ok']);self.assertEqual(r['profit_usd'],4)
        self.assertTrue(r['execution_enabled']);self.assertEqual(r['holdings'][0]['symbol'],'AAPL')
        self.assertFalse(r['formal_strategy_accepted']);self.assertNotIn('PRIVATE',json.dumps(r))

    def test_known_company_profile_is_public_and_unknown_symbols_are_labelled(self):
        self.value['holdings'][0]['symbol']='TIMB'
        known=self.read()
        profile={row['symbol']:row for row in known['company_profiles']}['TIMB']
        self.assertEqual(profile['name'],'TIM S.A.')
        self.assertIn('电信',profile['description'])
        self.assertEqual(profile['asset_type'],'stock')
        self.assertNotIn('PRIVATE',json.dumps(known))
        self.value['holdings'][0]['symbol']='UNLISTED'
        unknown=self.read()
        fallback={row['symbol']:row for row in unknown['company_profiles']}['UNLISTED']
        self.assertEqual(fallback['description'],'中文简介暂未收录。')

    def test_stale_dead_worker_or_wrong_profit_never_show_verified_pnl(self):
        for change in (dict(generated_at=self.now-1001),dict(profit_usd=5),dict(live_authorized=True),dict(mode='live')):
            original=dict(self.value);self.value.update(change)
            with self.subTest(change=change):self.assertFalse(self.read()['accounting_ok'])
            self.value=original
        self.heartbeat.write_text(json.dumps(dict(mode='paper',generated_at=self.now-76)))
        self.assertFalse(self.read()['execution_enabled'])

    def test_stale_but_arithmetically_valid_pilot_is_labelled_as_last_verified(self):
        # A stopped worker must not expose stale money as current. Its last
        # complete, internally consistent snapshot remains useful if it is
        # explicitly labelled and the old observer is not substituted for it.
        self.value.update(generated_at=self.now-900,account_observed_at=self.now-901,
            reconciliation_status='reconciled',reconciliation_findings=[],
            last_verified_account=dict(account_observed_at=self.now-901,
                cash_usd=9600,equity_usd=10004,profit_usd=4,return_pct=.04,
                positions_count=1,open_orders_count=1,holdings=[dict(symbol='AAPL',
                    quantity=2,average_cost_usd=200,reference_price_usd=202,
                    unrealized_usd=4)],recent_trades=[],open_orders=[]))
        self.heartbeat.write_text(json.dumps(dict(mode='paper',generated_at=self.now-800)))
        r=self.read()
        self.assertFalse(r['accounting_ok'])
        self.assertIsNone(r['equity_usd'])
        self.assertEqual(r['system_status'],'模拟试运行｜最近对账已过期')
        self.assertEqual(r['last_verified_account']['equity_usd'],10004)
        self.assertEqual(r['last_verified_account']['holdings'][0]['symbol'],'AAPL')
        self.assertTrue(r['last_verified_account']['stale'])

    def test_invalid_stale_pilot_does_not_become_last_verified(self):
        self.value.update(generated_at=self.now-900,account_observed_at=self.now-901,
            profit_usd=5,reconciliation_status='reconciled',reconciliation_findings=[],
            last_verified_account=dict(account_observed_at=self.now-901,
                cash_usd=9600,equity_usd=10005,profit_usd=5,return_pct=.05,
                positions_count=1,open_orders_count=1,holdings=[dict(symbol='AAPL',
                    quantity=2,average_cost_usd=200,reference_price_usd=202,
                    unrealized_usd=4)],recent_trades=[],open_orders=[]))
        self.heartbeat.write_text(json.dumps(dict(mode='paper',generated_at=self.now-800)))
        r=self.read()
        self.assertFalse(r['accounting_ok'])
        self.assertIsNone(r['last_verified_account'])

    def test_invalid_pilot_file_does_not_fall_back_to_pristine_observer(self):
        from dashboard import read_us_snapshot
        self.path.write_text('{}')
        r=read_us_snapshot(self.path.with_name('status.json'),pilot_path=self.path,now=self.now)
        self.assertFalse(r['accounting_ok']);self.assertIsNone(r['profit_usd'])

    def test_reconciliation_reason_protection_order_and_review_cursor_are_public(self):
        self.value.update(status='reconciliation_pending',
            reasons=['native_protection_out_of_session_exposure'],
            reconciliation_status='vetoed',
            reconciliation_findings=['native_protection_out_of_session_exposure'],
            open_orders=[dict(symbol='TIMB',side='sell',kind='stop',quantity=42,
                filled_quantity=0,status='new',time_in_force='gtc',limit_price_usd=None,
                stop_price_usd=17.35,updated_at=self.now-30)],
            review_cursor_sequence=1634,review_head_sequence=1634,review_backlog=False,
            max_daily_entries=8,entries_used_today=1)
        r=self.read()
        self.assertEqual(r['pilot_status'],'reconciliation_pending')
        self.assertEqual(r['reconciliation_findings'],['native_protection_out_of_session_exposure'])
        self.assertEqual(r['open_orders'][0]['stop_price_usd'],17.35)
        self.assertEqual(r['review_cursor_sequence'],1634)
        self.assertEqual(r['max_daily_entries'],8)
        self.assertEqual(r['entries_remaining_today'],7)

    def test_last_verified_account_remains_visible_when_the_current_cycle_fails(self):
        self.value.update(accounting_ok=False,status='reconciliation_pending',
            reasons=['reconciliation_unavailable'],cash_usd=None,equity_usd=None,
            profit_usd=None,return_pct=None,positions_count=None,open_orders_count=1,
            last_verified_account=dict(account_observed_at=self.now-120,
                cash_usd=9256.17,equity_usd=10119.69,profit_usd=119.69,return_pct=1.1969,
                positions_count=1,open_orders_count=1,
                holdings=[dict(symbol='TIMB',quantity=42,average_cost_usd=17.71,
                    reference_price_usd=20.56,unrealized_usd=119.7)],
                recent_trades=[],open_orders=[]))
        r=self.read()
        self.assertFalse(r['accounting_ok'])
        self.assertEqual(r['last_verified_account']['equity_usd'],10119.69)
        self.assertEqual(r['last_verified_account']['holdings'][0]['symbol'],'TIMB')
        self.assertEqual(r['last_verified_account']['observed_at'],self.now-120)


if __name__=='__main__':unittest.main()
