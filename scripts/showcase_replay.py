"""Run a user JSONL file or a time-shifted METAR showcase through Kafka."""

import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from src.replay import load_events
from src.replay import main as replay
from src.schemas import HazardLayer

BASELINE = Path("data/replay/metar.baseline.jsonl")
PIREP_SAMPLE = Path("data/samples/pirep.raw.jsonl")
DEMO_ROUNDS = {"short": 1, "recovery": 400}


def demo_metars(start, rounds, run_id):
    by_airport = {}
    for event in load_events(BASELINE, "metar"):
        by_airport.setdefault(event.airport_id, []).append(event)
    for hour, count in enumerate((1, rounds, 1)):
        observed = start + timedelta(hours=hour, minutes=15)
        for turn in range(count):
            for airport, observations in by_airport.items():
                sample = observations[(hour + turn) % len(observations)]
                yield sample.model_copy(
                    update={
                        "event_id": f"showcase-{run_id}-{airport}-{hour}-{turn}",
                        "event_time": observed,
                        "raw_text": re.sub(
                            r"\b\d{6}Z\b", f"{observed:%d%H%MZ}", sample.raw_text, count=1
                        ),
                    }
                )


def publish(path, input_type, rate):
    return replay(["--input", str(path), "--type", input_type, "--rate", rate])


def main():
    rate = os.getenv("REPLAY_RATE", "20")
    if path := os.getenv("REPLAY_INPUT"):
        return publish(path, os.getenv("REPLAY_TYPE", "metar.raw"), rate)

    demo = os.getenv("REPLAY_DEMO", "short")
    try:
        rounds = DEMO_ROUNDS[demo]
    except KeyError:
        raise SystemExit("Set DEMO=short or DEMO=recovery") from None
    now = datetime.now(UTC)
    start = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=3)
    run_id = uuid4().hex
    with TemporaryDirectory() as directory:
        metar_path = Path(directory) / "metar.jsonl"
        metar_path.write_text(
            "".join(f"{event.model_dump_json()}\n" for event in demo_metars(start, rounds, run_id)),
            encoding="utf-8",
        )
        print(f"Publishing {demo} METAR showcase starting at {start.isoformat()}", flush=True)
        if code := publish(metar_path, "metar.raw", rate):
            return code

        sample = load_events(PIREP_SAMPLE, "pirep")[-1]
        report = sample.model_copy(
            update={
                "event_id": f"showcase-{run_id}-pirep",
                "event_time": now,
                "raw_text": re.sub(r"(/TM )\d{4}\b", rf"\g<1>{now:%H%M}", sample.raw_text),
                "turbulence": [HazardLayer(intensity="LGT")],
                "altitude_ft_msl": 9000,
            }
        )
        pirep_path = Path(directory) / "pirep.jsonl"
        pirep_path.write_text(f"{report.model_dump_json()}\n", encoding="utf-8")
        return publish(pirep_path, "pirep.raw", rate)


if __name__ == "__main__":
    raise SystemExit(main())
