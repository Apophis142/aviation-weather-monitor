import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from scripts import showcase_replay
from src.replay import load_events


@pytest.fixture
def publication(monkeypatch):
    now = datetime(2026, 12, 1, 0, tzinfo=UTC)

    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    def capture(argv):
        _, path, _, input_type, _, rate = argv
        calls.append((input_type, rate, load_events(Path(path), input_type)))
        return 0

    calls = []
    for name in ("REPLAY_INPUT", "REPLAY_DEMO", "REPLAY_TYPE", "REPLAY_RATE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(showcase_replay, "datetime", FixedClock)
    monkeypatch.setattr(showcase_replay, "replay", capture)
    return now, calls


def test_default_showcase_publishes_36_hours_and_one_pirep(publication, monkeypatch):
    now, calls = publication
    monkeypatch.setenv("REPLAY_RATE", "35")
    assert showcase_replay.main() == 0

    (metar_type, metar_rate, metars), (pirep_type, pirep_rate, pireps) = calls
    assert (metar_type, metar_rate) == ("metar.raw", "35")
    assert (pirep_type, pirep_rate) == ("pirep.raw", "35")

    airports = {event.airport_id for event in metars}
    hours = [now - timedelta(hours=offset) for offset in range(35, -1, -1)]
    assert len(airports) == 30
    assert "EHAM" in airports
    assert Counter((event.event_time.replace(minute=0), event.airport_id) for event in metars) == {
        (hour, airport): 1 for hour in hours for airport in airports
    }
    times = [event.event_time for event in metars]
    assert times == sorted(times)
    assert times[-1] == now
    assert all(
        re.search(r"\b\d{6}Z\b", event.raw_text)[0] == f"{event.event_time:%d%H%MZ}"
        for event in metars
    )

    (pirep,) = pireps
    assert pirep.event_time == now
    assert "/TM 0000" in pirep.raw_text
    from src.nlp_worker import enrich

    result = enrich(pirep)
    assert result.hazards == ["precipitation"] and result.flight_phase == "descent"
    assert pirep.altitude_ft_msl == 9000
    assert [layer.intensity for layer in pirep.turbulence] == ["LGT"]

    ids = {event.event_id for event in [*metars, pirep]}
    assert len(ids) == len(metars) + 1
    assert all(event_id.startswith("showcase-") for event_id in ids)
    assert showcase_replay.main() == 0
    assert ids.isdisjoint(event.event_id for _, _, events in calls[2:] for event in events)


def test_recovery_expands_previous_hour_for_two_minute_run(publication, monkeypatch):
    now, calls = publication
    monkeypatch.setenv("REPLAY_DEMO", "recovery")
    assert showcase_replay.main() == 0

    (metar_type, metar_rate, metars), (pirep_type, _, pireps) = calls
    assert (metar_type, metar_rate) == ("metar.raw", "20")
    assert len(metars) == len({event.event_id for event in metars}) == 2400
    airports = {event.airport_id for event in metars}
    assert len(airports) == 30
    times = [event.event_time for event in metars]
    assert times == sorted(times)
    assert times[-1] == now
    assert Counter((event.event_time.replace(minute=0), event.airport_id) for event in metars) == {
        (now - timedelta(hours=offset), airport): 45 if offset == 1 else 1
        for offset in range(36)
        for airport in airports
    }
    assert pirep_type == "pirep.raw"
    assert len(pireps) == 1


def test_custom_file_bypasses_showcase(monkeypatch):
    calls = []

    def capture(argv):
        calls.append(argv)
        return 7

    monkeypatch.setenv("REPLAY_INPUT", "custom.jsonl")
    monkeypatch.setenv("REPLAY_TYPE", "pirep.raw")
    monkeypatch.setenv("REPLAY_RATE", "9")
    monkeypatch.setenv("REPLAY_DEMO", "unknown")
    monkeypatch.setattr(showcase_replay, "replay", capture)
    assert showcase_replay.main() == 7
    assert calls == [["--input", "custom.jsonl", "--type", "pirep.raw", "--rate", "9"]]


def test_metar_delivery_failure_skips_pirep(monkeypatch):
    calls = []

    def fail(argv):
        calls.append(argv)
        return 7

    monkeypatch.delenv("REPLAY_INPUT", raising=False)
    monkeypatch.setenv("REPLAY_DEMO", "recovery")
    monkeypatch.setattr(showcase_replay, "replay", fail)
    assert showcase_replay.main() == 7
    assert [argv[3] for argv in calls] == ["metar.raw"]
