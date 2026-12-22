"""Build reproducible offline METAR replay datasets from a fixed AWC snapshot."""

import argparse
import csv
import hashlib
import json
import re
import shutil
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

from src.normalize import kafka_message, normalize, rows
from src.schemas import Metar

ROOT = Path(__file__).resolve().parents[1]
SOURCE_STEM = "awc-metar-20261221T1658Z"
DEFAULT_SOURCE = ROOT / "data" / "replay" / "source" / f"{SOURCE_STEM}.json"
DEFAULT_OUTPUT = ROOT / "data" / "replay"
API_URL = (
    "https://aviationweather.gov/api/data/metar"
    "?ids=LFPG%2CEDDF%2CEHAM%2CKDEN%2CEGLL%2CKSFO&format=json&hours=6"
)
RETRIEVED_AT_UTC = "2026-12-21T16:58:44Z"
PLACEHOLDER_INGESTED_AT = datetime(2026, 12, 21, 17, 0, tzinfo=UTC)
STATIONS = ("LFPG", "EDDF", "EHAM", "KDEN", "EGLL", "KSFO")
SYNTHETIC_MULTIPLIER = 10

CSV_COLUMNS = (
    "raw_text",
    "station_id",
    "observation_time",
    "latitude",
    "longitude",
    "temp_c",
    "dewpoint_c",
    "wind_dir_degrees",
    "wind_speed_kt",
    "wind_gust_kt",
    "visibility_statute_mi",
    "altim_in_hg",
    "wx_string",
    "sky_cover",
    "cloud_base_ft_agl",
    "sky_cover_2",
    "cloud_base_ft_agl_2",
    "sky_cover_3",
    "cloud_base_ft_agl_3",
    "sky_cover_4",
    "cloud_base_ft_agl_4",
    "flight_category",
)
METAR_DATE = re.compile(r"^((?:METAR|SPECI)\s+[A-Z0-9]{4}\s+)(\d{2})(\d{4}Z)\b")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def iso_z(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def as_text(value) -> str:
    return "" if value is None else str(value)


def api_record_to_row(record: dict) -> dict[str, str]:
    """Adapt an AWC Data API JSON record to the columns read by src.normalize."""
    row = {name: "" for name in CSV_COLUMNS}
    row.update(
        raw_text=as_text(record.get("rawOb")),
        station_id=as_text(record.get("icaoId")),
        observation_time=iso_z(datetime.fromtimestamp(record["obsTime"], UTC)),
        latitude=as_text(record.get("lat")),
        longitude=as_text(record.get("lon")),
        temp_c=as_text(record.get("temp")),
        dewpoint_c=as_text(record.get("dewp")),
        wind_dir_degrees=as_text(record.get("wdir")),
        wind_speed_kt=as_text(record.get("wspd")),
        wind_gust_kt=as_text(record.get("wgst")),
        visibility_statute_mi=as_text(record.get("visib")),
        wx_string=as_text(record.get("wxString")),
        flight_category=as_text(record.get("fltCat")),
    )
    altitude = record.get("altim")
    if altitude is not None:
        # AWC API reports altimeter in hPa; src.normalize expects inches of mercury.
        row["altim_in_hg"] = f"{float(altitude) / 33.8638867:.8f}"
    for index, layer in enumerate((record.get("clouds") or [])[:4], 1):
        suffix = "" if index == 1 else f"_{index}"
        row[f"sky_cover{suffix}"] = as_text(layer.get("cover"))
        row[f"cloud_base_ft_agl{suffix}"] = as_text(layer.get("base"))
    return row


def write_source_csv(records: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    ordered = sorted(
        records,
        key=lambda record: (record["obsTime"], record.get("icaoId", ""), record.get("rawOb", "")),
    )
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=CSV_COLUMNS, lineterminator="\n")
        writer.writeheader()
        for record in ordered:
            writer.writerow(api_record_to_row(record))


def load_baseline(source_csv: Path) -> list[Metar]:
    baseline: list[Metar] = []
    seen: set[str] = set()
    for row in rows(source_csv):
        event = normalize(row, PLACEHOLDER_INGESTED_AT)
        if not isinstance(event, Metar):
            raise ValueError(f"{source_csv}: expected only METAR records")
        if event.airport_id not in STATIONS:
            raise ValueError(f"{source_csv}: unexpected airport {event.airport_id!r}")
        if event.event_id in seen:
            raise ValueError(f"{source_csv}: duplicate event_id {event.event_id!r}")
        seen.add(event.event_id)
        topic, key, _ = kafka_message(event)
        if (topic, key) != ("metar.raw", event.airport_id):
            raise ValueError(f"{source_csv}: unexpected Kafka key for {event.event_id!r}")
        baseline.append(event)
    if not baseline:
        raise ValueError(f"{source_csv}: no METAR observations")
    missing = set(STATIONS) - {event.airport_id for event in baseline}
    if missing:
        raise ValueError(f"{source_csv}: missing stations {sorted(missing)}")
    baseline.sort(key=lambda event: (event.event_time, event.airport_id, event.event_id))
    return baseline


def build_duplicates(baseline: list[Metar]) -> tuple[list[Metar], list[dict]]:
    by_airport: dict[str, list[int]] = defaultdict(list)
    for index, event in enumerate(baseline):
        by_airport[event.airport_id].append(index)

    first = {airport: indexes[0] for airport, indexes in by_airport.items()}
    middle = {airport: indexes[len(indexes) // 2] for airport, indexes in by_airport.items()}
    result: list[Metar] = []
    duplicates: list[dict] = []

    for index, event in enumerate(baseline):
        result.append(event)
        if index == first[event.airport_id]:
            result.append(event)
            duplicates.append(
                {
                    "position": len(result),
                    "event_id": event.event_id,
                    "airport_id": event.airport_id,
                    "original_position": index + 1,
                    "kind": "immediate",
                }
            )

    for airport in STATIONS:
        original_index = middle[airport]
        event = baseline[original_index]
        result.append(event)
        duplicates.append(
            {
                "position": len(result),
                "event_id": event.event_id,
                "airport_id": airport,
                "original_position": original_index + 1,
                "kind": "after_later_events",
            }
        )
    return result, duplicates


def build_late(baseline: list[Metar]) -> tuple[list[Metar], list[dict], dict[str, list[str]]]:
    by_airport: dict[str, list[Metar]] = defaultdict(list)
    for event in baseline:
        by_airport[event.airport_id].append(event)

    opening: list[Metar] = []
    closing: list[Metar] = []
    late: list[Metar] = []
    late_meta: list[tuple[Metar, datetime, Metar]] = []

    for airport in STATIONS:
        events = sorted(by_airport[airport], key=lambda event: event.event_time)
        by_hour: dict[datetime, list[Metar]] = defaultdict(list)
        for event in events:
            hour = event.event_time.replace(minute=0, second=0, microsecond=0)
            by_hour[hour].append(event)
        candidates = [
            (hour, hour_events)
            for hour, hour_events in sorted(by_hour.items())
            if len(hour_events) >= 2
        ]
        if not candidates:
            raise ValueError(f"{airport}: need at least two observations in one hour")
        hour, hour_events = candidates[0]
        close_event = events[-1]
        if close_event.event_time < hour + timedelta(hours=1, minutes=10):
            raise ValueError(f"{airport}: no observation closes the {iso_z(hour)} window")
        opening.append(hour_events[0])
        closing.append(close_event)
        late.append(hour_events[1])
        late_meta.append((hour_events[1], hour, close_event))

    # One event from each stage per partition: early open, later close, then late event.
    result = [*opening, *closing, *late]
    positions = {
        (event.event_id, event.event_time): index + 1 for index, event in enumerate(result)
    }
    late_info = []
    for event, hour, close_event in late_meta:
        late_info.append(
            {
                "position": positions[(event.event_id, event.event_time)],
                "event_id": event.event_id,
                "airport_id": event.airport_id,
                "event_time": iso_z(event.event_time),
                "closed_window_start": iso_z(hour),
                "closed_by_event_id": close_event.event_id,
                "closed_by_event_time": iso_z(close_event.event_time),
            }
        )
    per_airport = {
        airport: [opening[i].event_id, closing[i].event_id, late[i].event_id]
        for i, airport in enumerate(STATIONS)
    }
    return result, late_info, per_airport


def shift_metar_day(raw_text: str, day: int) -> str:
    match = METAR_DATE.match(raw_text)
    if not match:
        raise ValueError(f"Unsupported METAR text for day shift: {raw_text!r}")
    return f"{match.group(1)}{day:02d}{match.group(3)}{raw_text[match.end() :]}"


def build_synthetic(baseline: list[Metar], multiplier: int) -> list[Metar]:
    if multiplier < 1:
        raise ValueError("synthetic multiplier must be positive")
    result: list[Metar] = []
    for cycle in range(multiplier):
        day_shift = cycle - (multiplier - 1)
        for event in baseline:
            shifted_time = event.event_time + timedelta(days=day_shift)
            result.append(
                Metar.model_validate(
                    event.model_dump()
                    | {
                        "event_id": f"synthetic-{cycle:02d}-{event.event_id}",
                        "event_time": shifted_time,
                        "ingested_at": PLACEHOLDER_INGESTED_AT,
                        "raw_text": shift_metar_day(event.raw_text, shifted_time.day),
                    }
                )
            )
    return result


def write_jsonl(path: Path, events: list[Metar]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "".join(event.model_dump_json() + "\n" for event in events),
        encoding="utf-8",
    )


def prepare_data(
    source_json: Path = DEFAULT_SOURCE,
    output_dir: Path = DEFAULT_OUTPUT,
    *,
    synthetic_multiplier: int = SYNTHETIC_MULTIPLIER,
) -> dict:
    source_json = Path(source_json)
    output_dir = Path(output_dir)
    if not source_json.is_file():
        raise FileNotFoundError(source_json)
    records = json.loads(source_json.read_text(encoding="utf-8"))
    if not isinstance(records, list) or not records:
        raise ValueError(f"{source_json}: expected a non-empty JSON list")

    source_dir = output_dir / "source"
    source_dir.mkdir(parents=True, exist_ok=True)
    raw_json_out = source_dir / source_json.name
    if source_json.resolve() != raw_json_out.resolve():
        shutil.copyfile(source_json, raw_json_out)
    source_csv = source_dir / f"{source_json.stem}.csv"
    write_source_csv(records, source_csv)

    baseline = load_baseline(source_csv)
    duplicates, duplicate_positions = build_duplicates(baseline)
    late, late_arrivals, late_per_airport = build_late(baseline)
    synthetic = build_synthetic(baseline, synthetic_multiplier)

    files = {
        "metar.baseline.jsonl": baseline,
        "metar.duplicates.jsonl": duplicates,
        "metar.late.jsonl": late,
        f"metar.synthetic-{synthetic_multiplier}x.jsonl": synthetic,
    }
    for name, events in files.items():
        write_jsonl(output_dir / name, events)

    synthetic_name = f"metar.synthetic-{synthetic_multiplier}x.jsonl"
    manifest = {
        "schema_version": 1,
        "source": {
            "provider": "NOAA Aviation Weather Center (AWC)",
            "url": API_URL,
            "retrieved_at_utc": RETRIEVED_AT_UTC,
            "raw_json_file": f"source/{raw_json_out.name}",
            "raw_json_sha256": sha256_file(raw_json_out),
            "normalizer_csv_file": f"source/{source_csv.name}",
            "normalizer_csv_sha256": sha256_file(source_csv),
            "stations": list(STATIONS),
            "record_count": len(baseline),
        },
        "preparation": {
            "script": "scripts/prepare_replay_data.py",
            "placeholder_ingested_at": iso_z(PLACEHOLDER_INGESTED_AT),
            "ordering": "Sorted by (event_time, airport_id, event_id); replay overwrites ingested_at.",
            "normalizer": "src.normalize.normalize",
        },
        "files": {
            "metar.baseline.jsonl": {
                "kind": "real",
                "description": "Real AWC METAR observations in chronological order.",
                "count": len(baseline),
                "unique_event_ids": len({event.event_id for event in baseline}),
                "sha256": sha256_file(output_dir / "metar.baseline.jsonl"),
            },
            "metar.duplicates.jsonl": {
                "kind": "real-with-deliberate-duplicates",
                "description": (
                    "Real baseline plus an immediate and a delayed duplicate for each airport."
                ),
                "count": len(duplicates),
                "unique_event_ids": len({event.event_id for event in baseline}),
                "duplicate_deliveries": len(duplicates) - len(baseline),
                "duplicates": duplicate_positions,
                "sha256": sha256_file(output_dir / "metar.duplicates.jsonl"),
            },
            "metar.late.jsonl": {
                "kind": "real-reordered-for-late-arrival",
                "description": (
                    "For each airport: open an early window, send a closing later observation, "
                    "then deliver another observation from the closed early window."
                ),
                "count": len(late),
                "unique_event_ids": len({event.event_id for event in late}),
                "late_arrivals": late_arrivals,
                "per_airport_order": late_per_airport,
                "sha256": sha256_file(output_dir / "metar.late.jsonl"),
            },
            synthetic_name: {
                "kind": "synthetic-expansion",
                "synthetic": True,
                "description": (
                    "Labeled synthetic expansion of real observations with unique event IDs "
                    "and adjusted METAR day groups for higher-rate replay."
                ),
                "multiplier": synthetic_multiplier,
                "id_prefix": "synthetic-",
                "count": len(synthetic),
                "unique_event_ids": len({event.event_id for event in synthetic}),
                "sha256": sha256_file(output_dir / synthetic_name),
            },
        },
    }
    (output_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return manifest


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--synthetic-multiplier", type=int, default=SYNTHETIC_MULTIPLIER)
    args = parser.parse_args(argv)
    manifest = prepare_data(
        args.source, args.output_dir, synthetic_multiplier=args.synthetic_multiplier
    )
    for name, info in manifest["files"].items():
        print(f"{name}: {info['count']} events")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
