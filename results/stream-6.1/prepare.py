import argparse
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

parser = argparse.ArgumentParser(description="Prepare the isolated 6.1 controls.")
parser.add_argument("--midnight", action="store_true", help="close an hour across midnight UTC")
args = parser.parse_args()
now = datetime.now(UTC).replace(second=0, microsecond=0)
start = now.replace(minute=0) - timedelta(hours=2)
if args.midnight:
    midnight = (now - timedelta(minutes=10)).replace(hour=0, minute=0)
    start = midnight - timedelta(hours=1)
    if start < now.replace(minute=0) - timedelta(hours=23):
        parser.error("the 23:00 UTC window is outside Live's 24 hourly points; run after 00:10 UTC")

out = Path(os.getenv("E2E61_DIR", "data/local/e2e-6.1"))
out.mkdir(parents=True, exist_ok=True)


def z(value):
    return value.isoformat().replace("+00:00", "Z")


def read(name):
    return list(map(json.loads, Path(f"data/samples/{name}.raw.jsonl").read_text().splitlines()))


def write(name, *rows):
    (out / f"{name}.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))


first, second, closer = read("metar")
second.update(
    event_id="e2e61-metar-1",
    event_time=z(start + timedelta(minutes=5)),
    dewpoint_c=3,
    altimeter_hpa=1012,
)
first.update(
    event_id="e2e61-metar-2-alert",
    event_time=z(start + timedelta(minutes=30)),
    dewpoint_c=2,
    altimeter_hpa=1010,
)
closer.update(event_id="e2e61-metar-3-close", event_time=z(start + timedelta(minutes=70)))
# Keep the newest report alerting after the close, and use the same airport/partition.
for key in (
    "raw_text",
    "temperature_c",
    "wind_speed_kt",
    "wind_gust_kt",
    "visibility_m",
    "dewpoint_c",
    "altimeter_hpa",
):
    closer[key] = first[key]
for row in (second, first, closer):
    observed = datetime.fromisoformat(row["event_time"])
    tokens = row["raw_text"].split()
    tokens[1] = observed.strftime("%d%H%MZ")
    tokens[-1] = f"Q{row['altimeter_hpa']}"
    row["raw_text"] = " ".join(tokens)
    row["ingested_at"] = z(now)
write("metar-open", second, first, first)
write("metar-close", closer)
write(
    "metar-abort",
    closer
    | dict(
        event_id="e2e61-metar-abort",
        airport_id="ZZZZ",
        raw_text=closer["raw_text"].replace("EHAM", "ZZZZ", 1),
    ),
)
_, report = read("pirep")
# /TB LGT and /FL090 are already in the source report. Use a marked Live copy.
report.update(
    event_id="e2e61-pirep-raw",
    event_time=z(start + timedelta(minutes=40)),
    ingested_at=z(now),
    turbulence=[{"intensity": "LGT"}],
    altitude_ft_msl=9000,
    aircraft_ref="B738",
)
report["raw_text"] = report["raw_text"].replace(
    "/TM 2010", f"/TM {(start + timedelta(minutes=40)):%H%M}"
)
write("pirep-live", report)
print(f"window_start={z(start)}")
