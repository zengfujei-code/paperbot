import hashlib
import json
import sys
import time
import traceback
from datetime import datetime, timezone

from paperbot_us.alpaca import AlpacaDataClient
from paperbot_us.broker import PaperBroker
from paperbot_us.data import Calendar
from paperbot_us.execution_gates import ExecutionStateGate
import paperbot_us.pilot_runner as pilot_runner
from paperbot_us.replay_bridge import regular_bytes, strict_json


def main():
    config_path, config_sha256 = sys.argv[1:3]
    value = pilot_runner.configuration(config_path, config_sha256)
    data = object.__new__(AlpacaDataClient)
    broker = object.__new__(PaperBroker)
    broker._transport = lambda *args: None
    broker._clock = lambda: datetime.now(timezone.utc)
    start = datetime.now(timezone.utc)
    calendar = Calendar([], start=start.date().isoformat(), end=(start + __import__("datetime").timedelta(days=1)).date().isoformat())
    data.calendar = lambda start, end: calendar
    original_data = pilot_runner.AlpacaDataClient.from_environment
    original_broker = pilot_runner.PaperBroker.from_environment
    pilot_runner.AlpacaDataClient.from_environment = classmethod(lambda cls: data)
    pilot_runner.PaperBroker.from_environment = classmethod(lambda cls: broker)
    try:
        d = pilot_runner.build(value)
    finally:
        pilot_runner.AlpacaDataClient.from_environment = original_data
        pilot_runner.PaperBroker.from_environment = original_broker
    state = d["state"]
    raw = regular_bytes(state / "registry.json", 8192)
    if hashlib.sha256(raw).hexdigest() != value["registry_sha256"]:
        raise ValueError("state origin changed")
    registry = strict_json(raw)
    checks = []
    if "full" in sys.argv[3:]:
        gate = ExecutionStateGate(
            replay=d["replay"],
            continuity_journal=state / "continuity.sqlite",
            expected_proof_sha256=registry["proof_sha256"],
            expected_completion_sha256=registry["completion_sha256"],
            baseline_seed_sha256=registry["baseline_seed_sha256"],
            paths=dict(
                book=d["book"].path,
                ledger=d["ledger"].path,
                baselines=d["baselines"].path,
                decisions=d["decisions"].path,
            ),
        )
        checks.append(
            (
                "gate",
                lambda: gate.verify(
                    book=d["book"],
                    ledger=d["ledger"],
                    baselines=d["baselines"],
                    decisions=d["decisions"],
                    now=datetime.now(timezone.utc),
                ),
            )
        )
    checks.extend(
        (
            ("original_book_replay", d["replay"].replay),
            ("broker_time_history", d["broker"]._transport._history),
            ("book", d["book"].verify),
            ("ledger", d["ledger"].verify),
            ("baselines", d["baselines"].replay),
            ("decisions", d["decisions"].verify),
        )
    )
    for name, fn in checks:
        started = time.monotonic()
        try:
            result = fn()
            print(name, "ok", round(time.monotonic() - started, 3), repr(result)[:200], flush=True)
        except Exception as error:
            print(
                name,
                "ERR",
                type(error).__name__,
                str(error),
                round(time.monotonic() - started, 3),
                flush=True,
            )
            traceback.print_exc()


if __name__ == "__main__":
    main()
