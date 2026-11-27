import json
import tempfile
import unittest
from datetime import datetime,timedelta,timezone
from pathlib import Path

from paperbot_us.position_watch import held_symbols


class PositionWatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'pilot.json';self.now=datetime(2026,11,27,17,0,tzinfo=timezone.utc)
        self.value=dict(schema=1,mode='paper',phase='experimental_pilot',generated_at=self.now.timestamp(),
            live_authorized=False,formal_strategy_accepted=False,accounting_ok=True,positions_count=2,
            holdings=[dict(symbol='TIMB',quantity=42),dict(symbol='AAPL',quantity=3)])

    def read(self,value=None):
        self.path.write_text(json.dumps(self.value if value is None else value),encoding='utf-8')
        return held_symbols(self.path,self.now)

    def test_verified_holdings_are_returned_in_snapshot_order(self):
        self.assertEqual(self.read(),('TIMB','AAPL'))
        self.assertEqual(held_symbols(None,self.now),())

    def test_stale_partial_or_unsafe_snapshot_is_never_treated_as_flat(self):
        cases=(
            {**self.value,'generated_at':(self.now-timedelta(seconds=1021)).timestamp()},
            {**self.value,'accounting_ok':False},
            {**self.value,'live_authorized':True},
            {**self.value,'positions_count':3},
            {**self.value,'holdings':self.value['holdings']+[dict(symbol='TIMB',quantity=1)],'positions_count':3},
            {**self.value,'holdings':[dict(symbol='bad symbol',quantity=1)],'positions_count':1},
            {**self.value,'holdings':[dict(symbol='AAPL',quantity=0)],'positions_count':1},
        )
        for value in cases:
            with self.subTest(value=value),self.assertRaises(ValueError):self.read(value)

    def test_empty_verified_snapshot_is_flat_only_with_zero_count(self):
        self.assertEqual(self.read({**self.value,'positions_count':0,'holdings':[]}),())
        with self.assertRaises(ValueError):self.read({**self.value,'positions_count':0})


if __name__=='__main__':unittest.main()
