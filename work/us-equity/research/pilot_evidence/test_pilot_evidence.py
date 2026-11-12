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
        self.daily = datetime(2026, 11, 12, 22, 5, tzinfo=timezone.utc)
        self.final = datetime(2026, 11, 24, 13, 50, tzinfo=timezone.utc)
        self.calls = 0

    def audit(self, when):
        self.calls += 1
        return dict(observed_at=when.isoformat(), mode='paper', capital_usd=10000,
                    approved_at='2026-10-25T13:42:54.847069+00:00',
                    expires_at='2026-11-24T13:42:54.847069+00:00',
                    authorization_elapsed=when>=self.final, live_authorized=False,
                    formal_strategy_accepted=False, latest_account=dict(reconciled=True),
                    completed_verified_calendar_sessions=2,
                    near_close_observations=[dict(day='2026-10-27')],
                    missing_close_days=['2026-10-28'],
                    disputed_calendar_days=[], unknown_calendar_days=[],
                    orders=dict(integrity_verified=True), orders_with_fills=1)

    def test_after_close_retry_preserves_original_evidence(self):
        self.assertEqual(publish_due(self.root,self.daily-timedelta(seconds=1),self.audit)['status'],'awaiting_window')
        self.assertEqual(self.calls,0)
        self.assertEqual(publish_due(self.root,self.daily,self.audit)['status'],'written')
        path = self.root/'2026-11-12.json'
        first = path.read_bytes()
        self.assertEqual(publish_due(self.root,self.daily+timedelta(minutes=15),self.audit)['status'],'retained')
        self.assertEqual(path.read_bytes(),first)
        self.assertEqual(self.calls,1)
        self.assertFalse(json.loads(first)['body']['session_coverage_complete'])

    def test_final_report_requires_expiry_and_refuses_corrupted_evidence(self):
        self.assertEqual(publish_due(self.root,self.final-timedelta(seconds=1),self.audit)['status'],'awaiting_window')
        with self.assertRaises(ValueError):
            publish_due(self.root,self.final,lambda at: dict(self.audit(at),authorization_elapsed=False))
        path = self.root/'authorization-end.json'
        self.assertFalse(path.exists())
        self.assertEqual(publish_due(self.root,self.final,self.audit)['status'],'written')
        body = json.loads(path.read_bytes())
        self.assertEqual(body['body']['kind'],'authorization_end')
        self.assertFalse(body['body']['evidence']['formal_strategy_accepted'])
        body['body']['evidence']['capital_usd']=9999
        path.write_text(json.dumps(body),encoding='utf-8')
        with self.assertRaises(ValueError):
            publish_due(self.root,self.final+timedelta(minutes=20),self.audit)
