import gzip
from pathlib import Path

import pytest
from pydantic import ValidationError

from scripts.inspect_awc import inspect_snapshot
from src.schemas import INPUTS, Metar

SAMPLES = Path(__file__).resolve().parents[1] / "data" / "samples"


@pytest.mark.parametrize("topic", INPUTS)
def test_samples(topic):
    model, key = INPUTS[topic]
    lines = (SAMPLES / f"{topic}.jsonl").read_text().splitlines()
    events = [model.model_validate_json(line) for line in lines]
    assert events and all(getattr(event, key) for event in events)
    assert len({event.event_id for event in events}) == len(events)


def test_metar_time_and_missing_values():
    line = (SAMPLES / "metar.raw.jsonl").read_text().splitlines()[1]
    event = Metar.model_validate_json(line)
    assert event.visibility_m is None
    fields = event.model_dump()
    fields["event_time"] = "2026-12-12T21:30:00+01:00"
    assert Metar(**fields).event_time == event.event_time
    for invalid in [{"lat": 91}, {"wind_speed_kt": -1}, {"event_time": "2026-12-12T20:30:00"}]:
        with pytest.raises(ValidationError):
            Metar(**(fields | invalid))


def test_snapshot(tmp_path, capsys):
    path = tmp_path / "reports.csv.gz"
    with gzip.open(path, "wt") as stream:
        stream.write('metadata\nraw_text,remarks\nA,"MOD, TURB"\nB,\n')
    inspect_snapshot(path)
    assert "remarks: 1/2 'MOD, TURB'" in capsys.readouterr().out
