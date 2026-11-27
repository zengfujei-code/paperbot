import json,tempfile,time,unittest
from pathlib import Path
from unittest.mock import patch


class PilotDashboardTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'pilot.json';self.now=time.time()
        self.value=dict(schema=1,mode='paper',phase='experimental_pilot',capital_usd=10000,
            execution_enabled=True,formal_strategy_accepted=False,live_authorized=False,
            generated_at=self.now-10,status='observing_signal',action='hold',symbol='AAPL',reasons=[],
            accounting_ok=True,cash_usd=9600,equity_usd=10004,profit_usd=4,return_pct=.04,
            account_snapshot_current=True,account_observed_at=self.now-10,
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
        self.assertTrue(r['account_snapshot_current'])
        self.assertFalse(r['formal_strategy_accepted']);self.assertNotIn('PRIVATE',json.dumps(r))

    def test_last_verified_account_remains_visible_during_a_pending_cycle(self):
        account={name:self.value[name] for name in ('cash_usd','equity_usd','profit_usd','return_pct',
            'account_observed_at','positions_count','open_orders_count','holdings')}
        account['recent_trades']=[]
        self.value.update(accounting_ok=False,status='reconciliation_pending',execution_enabled=False,
            cash_usd=None,equity_usd=None,profit_usd=None,return_pct=None,positions_count=None,
            open_orders_count=None,holdings=[],last_verified_account=account)
        result=self.read()
        self.assertTrue(result['accounting_ok'])
        self.assertFalse(result['account_snapshot_current'])
        self.assertEqual(result['profit_usd'],4)
        self.assertEqual(result['holdings'][0]['symbol'],'AAPL')
        self.assertEqual(result['account_observed_at'],self.now-10)

    def test_expected_off_session_protection_warning_is_labelled_accurately(self):
        self.value.update(status='reconciliation_pending',
            reasons=['native_protection_out_of_session_exposure'])
        result=self.read()
        self.assertEqual(result['system_status'],'模拟试运行｜休市，保护单待开盘核验')
        self.assertTrue(result['accounting_ok'])
        self.assertTrue(result['execution_enabled'])

    def test_open_stop_is_allowlisted_and_invalid_or_old_details_are_distinct(self):
        self.assertIsNone(self.read()['open_orders'])
        order=dict(symbol='AAPL',side='sell',kind='stop',quantity=2,filled_quantity=0,status='new',
            time_in_force='gtc',limit_price_usd=None,stop_price_usd=187.50,
            updated_at=self.now-12,broker_order_id='PRIVATE_ORDER',client_order_id='PRIVATE_CLIENT')
        self.value['open_orders']=[order]
        result=self.read()
        self.assertEqual(result['open_orders'][0]['stop_price_usd'],187.50)
        self.assertNotIn('PRIVATE',json.dumps(result))
        for change in (dict(filled_quantity=2),dict(stop_price_usd=None),dict(limit_price_usd=180),
                       dict(updated_at=self.now),dict(status='filled'),dict(kind='market')):
            with self.subTest(change=change):
                self.value['open_orders']=[{**order,**change}]
                invalid=self.read()
                self.assertIsNone(invalid['open_orders'])
                self.assertTrue(invalid['accounting_ok'])
        self.value['open_orders']=[]
        self.assertIsNone(self.read()['open_orders'])
        self.value['open_orders_count']=0
        self.assertEqual(self.read()['open_orders'],[])

    def test_broker_orders_have_independent_freshness_and_allowlist(self):
        from dashboard import _read_broker_open_orders
        value=dict(schema=1,mode='paper',source='alpaca_paper',status='ok',
            observed_at=self.now-5,open_orders_count=1,open_orders=[dict(symbol='AAPL',
                side='sell',kind='stop',quantity=2,filled_quantity=0,status='new',time_in_force='gtc',
                stop_price_usd=187.5,limit_price_usd=None,updated_at=self.now-10,broker_id='PRIVATE')])
        self.path.write_text(json.dumps(value))
        snapshot=_read_broker_open_orders(self.path,now=self.now)
        self.assertEqual(snapshot['orders'][0]['stop_price_usd'],187.5)
        self.assertEqual(snapshot['count'],1)
        self.assertNotIn('PRIVATE',json.dumps(snapshot))
        self.assertIsNone(_read_broker_open_orders(self.path,now=self.now+121))
        self.path.write_text(json.dumps({**value,'open_orders_count':0}))
        self.assertIsNone(_read_broker_open_orders(self.path,now=self.now))

    def test_shadow_research_is_allowlisted_and_stale_or_private_data_is_hidden(self):
        from dashboard import read_us_shadow_regime
        path=self.path.with_name('shadow-regime.json')
        value=dict(schema=1,mode='paper',execution_enabled=False,source_ready=True,
            generated_at=self.now-4,status='collecting',settled_cohorts=6,pending_cohorts=2,
            report_session_days=['2026-11-27'],account_id='PRIVATE_ACCOUNT',
            regime_selection=dict(model_status='awaiting_history',calibration_days=[],selection_days=[],
                private='PRIVATE_REGIME'),
            policies=dict(reference=dict(sampled_entries=14,
                    scenarios={'2':dict(net_pnl_usd=-8.2,cost_usd=8.5),
                               '10':dict(net_pnl_usd=-29.9,cost_usd=30.2)}),
                aggressive=dict(sampled_entries=23,
                    scenarios={'2':dict(net_pnl_usd=-2.7,cost_usd=14.0),
                               '10':dict(net_pnl_usd=-37.9,cost_usd=49.2)}),
                private='PRIVATE_POLICY'))
        path.write_text(json.dumps(value))
        result=read_us_shadow_regime(path,now=self.now)
        self.assertEqual(result['model_status'],'awaiting_history')
        self.assertEqual(result['settled_cohorts'],6)
        self.assertEqual(result['policies']['aggressive']['scenarios']['10']['net_pnl_usd'],-37.9)
        self.assertNotIn('PRIVATE',json.dumps(result))
        self.assertEqual(read_us_shadow_regime(path,now=self.now+901)['status'],'unavailable')

    def test_stale_dead_worker_or_wrong_profit_never_show_verified_pnl(self):
        for change in (dict(generated_at=self.now-1001),dict(profit_usd=5),dict(live_authorized=True),dict(mode='live')):
            original=dict(self.value);self.value.update(change)
            with self.subTest(change=change):self.assertFalse(self.read()['accounting_ok'])
            self.value=original
        self.heartbeat.write_text(json.dumps(dict(mode='paper',generated_at=self.now-76)))
        self.assertFalse(self.read()['execution_enabled'])

    def test_invalid_pilot_file_does_not_fall_back_to_pristine_observer(self):
        from dashboard import read_us_snapshot
        self.path.write_text('{}')
        r=read_us_snapshot(self.path.with_name('status.json'),pilot_path=self.path,now=self.now)
        self.assertFalse(r['accounting_ok']);self.assertIsNone(r['profit_usd'])

    def test_current_scan_stays_visible_during_pilot_reconciliation(self):
        status = self.path.with_name('status.json')
        scan = dict(status='ok',as_of=self.now-5,pool_size=13210,checked_count=100,candidate_count=4)
        status.write_text(json.dumps(dict(schema=1,mode='paper',currency='USD',capital_usd=10000,
            phase='observing',execution_enabled=False,paper_started_at=None,generated_at=self.now-1,
            status='account_unreconciled',scan=scan)))
        self.value.update(status='reconciliation_pending',execution_enabled=False,accounting_ok=False,
                          positions_count=None,open_orders_count=None)
        with patch('dashboard.US_STATUS_PATH',status):
            result = self.read()
        self.assertEqual(result['pilot_status'],'reconciliation_pending')
        self.assertFalse(result['accounting_ok'])
        self.assertIsNone(result['profit_usd'])
        self.assertEqual(result['scan'],scan)


if __name__=='__main__':unittest.main()
