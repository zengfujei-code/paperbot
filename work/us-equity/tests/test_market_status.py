from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import unittest

from paperbot_us.data import Bar, Calendar, Session
from paperbot_us.market_status import dashboard_symbols, market_snapshot, publish_market_status


class MarketStatusTests(unittest.TestCase):
    def setUp(self):
        self.friday=Session.from_alpaca(dict(date='2026-11-06',open='09:30',close='16:00'))
        self.monday=Session.from_alpaca(dict(date='2026-11-09',open='09:30',close='16:00'))
        self.now=self.monday.opens+timedelta(minutes=5)
        self.calls=[]
        self.rows=[]
        self.client=self

    def calendar(self,start,end):
        self.calls.append(('calendar',start,end))
        return Calendar([self.friday,self.monday],start=start,end=end)

    def bars(self,symbols,*,start,end):
        self.calls.append(('bars',symbols,start,end))
        return {'TIMB':self.rows}

    def bar(self,starts):
        return Bar('TIMB',starts,self.now,17,18,16,17.5,100)

    def test_before_first_closed_bar_uses_previous_regular_session_with_holes(self):
        self.rows=[self.bar(self.friday.opens),self.bar(self.friday.opens+timedelta(minutes=30))]
        data=market_snapshot(self.client,('TIMB',),clock=lambda:self.now)
        self.assertEqual(self.calls[-1],('bars',('TIMB',),self.friday.opens,self.friday.closes))
        chart=data['series']['TIMB']
        self.assertEqual(chart['session_date'],'2026-11-06')
        self.assertEqual(len(chart['bars']),2)
        self.assertEqual(chart['bars'][1][0]-chart['bars'][0][0],1800)

    def test_new_session_switches_to_first_completed_bar_and_ignores_extended_hours(self):
        self.now=self.monday.opens+timedelta(minutes=16)
        self.rows=[self.bar(self.friday.opens),self.bar(self.friday.closes+timedelta(minutes=15)),
                   self.bar(self.monday.opens)]
        data=market_snapshot(self.client,('TIMB',),clock=lambda:self.now)
        chart=data['series']['TIMB']
        self.assertEqual(chart['session_date'],'2026-11-09')
        self.assertEqual(chart['bars'],[[self.rows[-1].ends.timestamp(),17,18,16,17.5,100]])

    def test_invalid_or_future_provider_data_clears_projection(self):
        self.rows=[self.bar(self.monday.opens)]
        with TemporaryDirectory() as directory:
            path=Path(directory)/'market.json'
            data=publish_market_status(path,self.client,('TIMB',),clock=lambda:self.now)
            self.assertEqual(data['status'],'unavailable')
            self.assertNotIn('series',data)
            self.assertEqual(json.loads(path.read_text(encoding='utf-8')),data)

    def test_dashboard_selection_prioritizes_verified_holdings_and_deduplicates(self):
        snapshot=dict(mode='paper',details_ok=True,holdings=[dict(symbol='TIMB')],
            analysis=dict(decisions=[dict(symbol='MSFT'),dict(symbol='TIMB')]),
            model=dict(decisions=[dict(symbol='NVDA')]))
        self.assertEqual(dashboard_symbols(snapshot),('TIMB','MSFT','NVDA'))
        snapshot['details_ok']=False
        self.assertEqual(dashboard_symbols(snapshot),('MSFT','TIMB','NVDA'))
