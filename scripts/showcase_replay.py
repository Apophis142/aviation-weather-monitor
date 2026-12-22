"""Run a user JSONL file or a time-shifted METAR showcase through Kafka."""

import os
import re
from datetime import UTC, datetime, timedelta
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from src.replay import load_events
from src.replay import main as replay
from src.schemas import HazardLayer, Pirep

SHOWCASE = Path("data/showcase/metar.jsonl")
SHOWCASE_HOURS = 36
RECOVERY_ROUNDS = 45  # 30 stations × (35 single hours + 45 rounds) = 2,400 METAR.


def hour_start(value):
    return value.replace(minute=0, second=0, microsecond=0)


def retime_metar(sample, observed, event_id):
    return sample.model_copy(
        update={
            "event_id": event_id,
            "event_time": observed,
            "raw_text": re.sub(r"\b\d{6}Z\b", f"{observed:%d%H%MZ}", sample.raw_text, count=1),
        }
    )


def showcase_metars(start, now, run_id, demo):
    samples = load_events(SHOWCASE, "metar")
    first_hour = hour_start(samples[0].event_time)
    for source_hour, group in groupby(samples, key=lambda e: hour_start(e.event_time)):
        hour = start + (source_hour - first_hour)
        observations = list(group)
        if demo == "recovery" and hour == hour_start(now) - timedelta(hours=1):
            minutes = range(RECOVERY_ROUNDS)
        else:
            minutes = (now.minute if hour == hour_start(now) else 15,)
        for minute in minutes:
            observed = hour + timedelta(minutes=minute)
            for sample in observations:
                event_id = f"showcase-{run_id}-{sample.airport_id}-{observed:%Y%m%d%H%M}"
                yield retime_metar(sample, observed, event_id)


def publish(path, input_type, rate):
    return replay(["--input", str(path), "--type", input_type, "--rate", rate])


def main():
    rate = os.getenv("REPLAY_RATE", "20")
    if path := os.getenv("REPLAY_INPUT"):
        return publish(path, os.getenv("REPLAY_TYPE", "metar.raw"), rate)

    demo = os.getenv("REPLAY_DEMO", "short")
    if demo not in ("short", "recovery"):
        raise SystemExit("Set DEMO=short or DEMO=recovery")
    now = datetime.now(UTC)
    run_id = uuid4().hex
    start = hour_start(now) - timedelta(hours=SHOWCASE_HOURS - 1)
    metars = showcase_metars(start, now, run_id, demo)

    with TemporaryDirectory() as directory:
        metar_path = Path(directory) / "metar.jsonl"
        metar_path.write_text(
            "".join(f"{event.model_dump_json()}\n" for event in metars),
            encoding="utf-8",
        )
        print(f"Publishing {demo} METAR showcase starting at {start.isoformat()}", flush=True)
        if code := publish(metar_path, "metar.raw", rate):
            return code

        remarks = "LIGHT RAIN DURD"
        report = Pirep(
            event_id=f"showcase-{run_id}-pirep",
            event_time=now,
            ingested_at=datetime.now(UTC),
            airport_id=None,
            lat=52.31,
            lon=4.23,
            remarks=remarks,
            raw_text=f"EHAM UA /OV EHAM270020 /TM {now:%H%M} /FL090 /TP B738 /TB LGT /RM {remarks}",
            turbulence=[HazardLayer(intensity="LGT")],
            altitude_ft_msl=9000,
            aircraft_ref="B738",
        )
        pirep_path = Path(directory) / "pirep.jsonl"
        pirep_path.write_text(f"{report.model_dump_json()}\n", encoding="utf-8")
        return publish(pirep_path, "pirep.raw", rate)


if __name__ == "__main__":
    raise SystemExit(main())
