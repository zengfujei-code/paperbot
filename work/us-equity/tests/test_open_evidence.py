import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


class OpenEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        module_path = Path(__file__).resolve().parents[1] / "deploy" / "capture_open_evidence.py"
        spec = importlib.util.spec_from_file_location("capture_open_evidence", module_path)
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)

    def write(self, name, value):
        path = self.root / name
        path.write_text(json.dumps(value), encoding="utf-8")
        return path

    def test_public_snapshot_drops_private_fields_and_keeps_runtime_evidence(self):
        pilot = self.write(
            "pilot.json",
            {
                "status": "market_closed",
                "generated_at": 10,
                "accounting_ok": True,
                "execution_authorized": True,
                "execution_enabled": False,
                "live_authorized": False,
                "equity_usd": 10119.69,
                "holdings": [{"symbol": "TIMB", "quantity": 42}],
                "open_orders": [{"symbol": "TIMB", "side": "sell"}],
                "recent_trades": [{"symbol": "TIMB", "side": "buy"}],
                "account_id": "PRIVATE_ACCOUNT",
            },
        )
        model = self.write(
            "model.json",
            {
                "status": "market_closed",
                "generated_at": 11,
                "attempts_today": 0,
                "daily_limit": 500,
                "decisions": [{"symbol": "DV", "action": "buy", "reason": "ok", "key": "PRIVATE"}],
                "key": "PRIVATE",
            },
        )
        analysis = self.write(
            "analysis.json",
            {
                "status": "market_closed",
                "generated_at": 12,
                "decisions": [{"symbol": "TIMB", "reason": "rules_evaluated"}],
            },
        )
        status = self.write(
            "status.json",
            {"scan": {"status": "market_closed", "pool_size": 13198, "checked_count": 0}},
        )
        output = self.root / "open-evidence.json"
        with patch("sys.argv", [
            "capture",
            "--pilot", str(pilot),
            "--model", str(model),
            "--analysis", str(analysis),
            "--status", str(status),
            "--publish", str(output),
        ]):
            self.assertEqual(self.module.main(), 0)
        value = json.loads(output.read_text())
        self.assertEqual(value["pilot"]["holdings"][0]["symbol"], "TIMB")
        self.assertEqual(value["pilot"]["open_orders"][0]["side"], "sell")
        self.assertEqual(value["model"]["daily_limit"], 500)
        self.assertEqual(value["scan"]["pool_size"], 13198)
        dumped = json.dumps(value)
        self.assertNotIn("PRIVATE", dumped)
        self.assertNotIn("reason", value["model"]["decisions"][0])

    def test_source_links_and_oversized_documents_are_refused(self):
        target = self.write("target.json", {"status": "market_closed"})
        link = self.root / "link.json"
        try:
            link.symlink_to(target)
        except OSError:
            self.skipTest("symlink creation is unavailable")
        with self.assertRaises(ValueError):
            self.module._read(link)
        oversized = self.root / "large.json"
        oversized.write_bytes(b"{" + b"x" * self.module.MAX_BYTES + b"}")
        with self.assertRaises(ValueError):
            self.module._read(oversized)


if __name__ == "__main__":
    unittest.main()
