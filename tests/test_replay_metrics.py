from datetime import timedelta
from pathlib import Path

import pytest

from scripts.measure_replay import closing_events, wait_until
from scripts.replay_metrics import canonical, compare, finalize, measure, percentiles
from src.processor.core import HourlyState, detect_alerts, window_key
from src.replay import load_events


def test_percentiles():
    assert percentiles([]) == {"n": 0, "p50": None, "p95": None}
    assert percentiles(range(20, 0, -1)) == {"n": 20, "p50": 10, "p95": 19}


def test_samples():
    event = load_events(Path("data/samples/metar.raw.jsonl"), "metar")[0]
    start = event.ingested_at
    late = event.model_copy(
        update={"event_time": event.event_time - timedelta(hours=2), "event_id": "late"}
    )
    alerts = [a for e in (event, late) for a in detect_alerts(e, processed_at=start)]
    window = HourlyState(window_key(event))
    window.add(event)
    current = window.to_stats(processed_at=start + timedelta(milliseconds=5), is_final=False)
    final = window.to_stats(processed_at=start + timedelta(seconds=1), is_final=True)
    args = (
        {0: [event, event, late, late]},
        [current],
        alerts,
        {0: {"duplicate_count": 2, "late_count": 1}},
        2,
    )
    metrics, windows, accepted = measure(*args)
    assert metrics["processed_per_s"] == 2
    assert metrics["stats_per_s"] == 0.5
    assert metrics["alerts_per_s"] == len(alerts) / 2
    assert metrics["processing_ms"] == {"n": 1, "p50": 5, "p95": 5}
    assert finalize([final], windows, accepted)["finalization_ms"]["p95"] == 1000
    with pytest.raises(ValueError, match="final window"):
        finalize([final, final], windows, accepted)
    with pytest.raises(ValueError, match="missing snapshots"):
        measure(args[0], [], *args[2:])
    assert canonical([final]) == canonical([final.model_copy(update={"processed_at": start})])
    closing = closing_events({p: [event] for p in range(6)})
    assert len({e.event_id for e in closing}) == 6
    assert all(e.event_time == final.window_end + timedelta(minutes=10) for e in closing)


@pytest.mark.parametrize("field", ["alerts", "finals"])
def test_comparison(field):
    report = dict(
        sha256="id",
        target_rate=10,
        partitions={},
        order_sha256="x",
        counters={},
        alerts=[{"value": 1}],
        finals=[{"value": 1}],
    )
    compare(report, report.copy())
    for changed in ([], report[field] * 2, [{"value": 2}]):
        with pytest.raises(ValueError, match=field):
            compare(report, {**report, field: changed})


def test_deadline():
    with pytest.raises(TimeoutError):
        wait_until(0)


def test_failed_delivery(monkeypatch):
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from scripts import measure_replay

    result = SimpleNamespace(
        started_at=datetime.now(UTC),
        delivered=0,
        failed=1,
        partitions={},
        elapsed_seconds=1,
        achieved_rate=None,
        ok=False,
        failures=["timeout"],
    )
    monkeypatch.setattr(measure_replay, "replay_file", lambda *args, **kwargs: result)
    report = {}
    with pytest.raises(ValueError, match="delivery failed"):
        measure_replay.publish(
            SimpleNamespace(broker="test", sample=lambda: None), None, 10, "test-", report
        )
    assert report["failed"] == 1
