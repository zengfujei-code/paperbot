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
