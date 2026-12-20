"""Stream local AWC and IEM records into validated Kafka payloads."""

import argparse
import csv
import gzip
import re
import struct
import sys
from collections import Counter
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile

from .schemas import INPUTS, Metar, Pirep


def dbf_rows(path):
    """Read the fixed-width attributes of an IEM Shapefile without extracting it."""
    with ZipFile(path) as archive:
        files = [name for name in archive.namelist() if name.lower().endswith(".dbf")]
        if len(files) != 1:
            raise ValueError("Expected one DBF table")
        with archive.open(files[0]) as stream:
            count, size, width = struct.unpack_from("<IHH", stream.read(32), 4)
            fields = stream.read(size - 32)
            names, lengths = [], []
            for i in range(0, len(fields) - 31, 32):
                names.append(fields[i : i + 11].split(b"\0")[0].decode("ascii"))
                lengths.append(fields[i + 16])
            record = struct.Struct("c" + "".join(f"{n}s" for n in lengths))
            if record.size != width:
                raise ValueError("Invalid DBF record width")
            for _ in range(count):
                flag, *values = record.unpack(stream.read(width))
                if flag != b"*":
                    yield dict(
                        zip(names, (v.decode("latin1").strip() for v in values), strict=True)
                    )


def rows(path):
    if path.suffix == ".zip":
        yield from dbf_rows(path)
        return
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream)
        header = next((r for r in reader if "raw_text" in r or "REPORT" in r), None)
        if not header:
            raise ValueError(f"{path}: missing report header")
        for row in reader:
            if row:
                yield dict(zip(header, row, strict=True))


def number(value):
    if value.strip() in {"", "None"} or set(value.strip()) == {"*"}:
        return None
    return float(value)


def remarks(text):
    match = re.search(r"/\s*RM\b(.*)", text, re.I | re.S)
    if not match:
        return None
    # Retain free-text slashes, stopping only at another coded field.
    return (
        re.split(r"/(?:OV|TM|FL|TP|SK|WX|TA|WV|TB|IC)\b", match[1], flags=re.I)[0].strip() or None
    )


def normalize(row, ingested_at):
    if "report_type" in row and row["report_type"] != "PIREP":
        return None
    archive = "REPORT" in row
    if archive:
        time = datetime.strptime(row["VALID"], "%Y%m%d%H%M").replace(tzinfo=UTC)
        text, lat, lon = row["REPORT"], row["LAT"], row["LON"]
    else:
        time = datetime.fromisoformat(row["observation_time"])
        if time.tzinfo is None:
            raise ValueError("Missing UTC offset")
        time = time.astimezone(UTC)
        text, lat, lon = row["raw_text"], row["latitude"], row["longitude"]

    metar = "station_id" in row
    kind = "metar" if metar else "pirep"
    station = row["station_id"].strip() if metar else None
    identity = f"{time.isoformat()}|{station or ''}|{' '.join(text.split())}"
    latitude, longitude = number(lat), number(lon)
    # AWC uses (-99.99, -99.99) for some stations with unknown location.
    if (
        latitude is None
        or longitude is None
        or not (-90 <= latitude <= 90 and -180 <= longitude <= 180)
    ):
        latitude = longitude = None
    common = dict(
        event_id=f"{kind}-{sha256(identity.encode()).hexdigest()}",
        event_time=time,
        ingested_at=ingested_at,
        airport_id=station,
        raw_text=text,
        lat=latitude,
        lon=longitude,
    )
    if not metar:
        return Pirep(**common, remarks=remarks(text))
    visibility = row["visibility_statute_mi"].strip()
    miles = number(visibility.removesuffix("+"))
    return Metar(
        **common,
        temperature_c=number(row["temp_c"]),
        wind_speed_kt=number(row["wind_speed_kt"]),
        wind_gust_kt=number(row["wind_gust_kt"]),
        visibility_m=None if miles is None else round(miles * 1609.344, 3),
        visibility_is_lower_bound=visibility.endswith("+"),
    )


def kafka_message(event):
    topic = "metar.raw" if isinstance(event, Metar) else "pirep.raw"
    key = getattr(event, INPUTS[topic][1])
    return topic, key, event.model_dump_json()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument("--check", action="store_true", help="Only print counts")
    args = parser.parse_args()
    seen = set()
    for path in args.files:
        now = datetime.now(UTC)
        counts = Counter()
        for index, row in enumerate(rows(path), 1):
            try:
                event = normalize(row, now)
            except ValueError as exc:
                raise ValueError(f"{path}, record {index}: {exc}") from exc
            if event is None:
                counts["filtered"] += 1
            elif event.event_id in seen:
                counts["duplicates"] += 1
            else:
                seen.add(event.event_id)
                topic, _, payload = kafka_message(event)
                counts[topic] += 1
                if isinstance(event, Pirep) and event.remarks:
                    counts["with_remarks"] += 1
                if not args.check:
                    print(payload)
        print(path, dict(counts), file=sys.stderr)


if __name__ == "__main__":
    main()
