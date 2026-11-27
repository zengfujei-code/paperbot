from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest

from pilot_evidence import publish_due


class PilotEvidenceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.approved = datetime(2026, 11, 27, 17, 54, tzinfo=timezone.utc)
        self.daily = datetime(2026, 11, 30, 22, 5, tzinfo=timezone.utc)
        self.final = datetime(2026, 12, 27, 17, 54, tzinfo=timezone.utc)
        self.calls = 0

    def audit(self, when):
        self.calls += 1
        return dict(observed_at=when.isoformat(), mode='paper', capital_usd=10000,
                    approved_at=self.approved.isoformat(),
                    expires_at=self.final.isoformat(),
                    authorization_elapsed=when>=self.final, live_authorized=False,
                    formal_strategy_accepted=False, latest_account=dict(reconciled=True),
                    completed_verified_calendar_sessions=2,
                    near_close_observations=[dict(day='2026-11-30')],
                    missing_close_days=['2026-12-01'],
                    disputed_calendar_days=[], unknown_calendar_days=[],
                    orders=dict(integrity_verified=True), orders_with_fills=1)

    def publish(self, when, read_audit):
        return publish_due(self.root,when,read_audit,approved=self.approved,expires=self.final)

    def test_after_close_retry_preserves_original_evidence(self):
        self.assertEqual(self.publish(self.daily-timedelta(seconds=1),self.audit)['status'],'awaiting_window')
        self.assertEqual(self.calls,0)
        self.assertEqual(self.publish(self.daily,self.audit)['status'],'written')
        path = self.root/'2026-11-30.json'
        first = path.read_bytes()
        self.assertEqual(self.publish(self.daily+timedelta(minutes=15),self.audit)['status'],'retained')
        self.assertEqual(path.read_bytes(),first)
        self.assertEqual(self.calls,1)
        self.assertFalse(json.loads(first)['body']['session_coverage_complete'])

    def test_final_report_requires_expiry_and_refuses_corrupted_evidence(self):
        before_close = datetime(2026,12,25,22,4,tzinfo=timezone.utc)
        self.assertEqual(self.publish(before_close,self.audit)['status'],'awaiting_window')
        with self.assertRaises(ValueError):
            self.publish(self.final,lambda at: dict(self.audit(at),authorization_elapsed=False))
        path = self.root/'authorization-end.json'
        self.assertFalse(path.exists())
        self.assertEqual(self.publish(self.final,self.audit)['status'],'written')
        body = json.loads(path.read_bytes())
        self.assertEqual(body['body']['kind'],'authorization_end')
        self.assertFalse(body['body']['evidence']['formal_strategy_accepted'])
        body['body']['evidence']['capital_usd']=9999
        path.write_text(json.dumps(body),encoding='utf-8')
        with self.assertRaises(ValueError):
            self.publish(self.final+timedelta(minutes=20),self.audit)

    def test_window_boundaries_and_weekends_do_not_create_reports(self):
        self.assertEqual(self.publish(self.approved-timedelta(seconds=1),self.audit)['status'],'awaiting_window')
        weekend = datetime(2026,12,26,23,0,tzinfo=timezone.utc)
        self.assertEqual(self.publish(weekend,self.audit)['status'],'awaiting_window')
