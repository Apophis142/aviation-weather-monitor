"""Inspect local AWC CSV.gz snapshots without network requests."""

import csv
import gzip
import sys
from collections import Counter
from pathlib import Path


def inspect_snapshot(path: Path) -> None:
    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as stream:
        rows = csv.reader(stream)
        # AWC may include metadata before the header and repeated cloud fields.
        header = next((row for row in rows if "raw_text" in row), None)
        if not header:
            raise ValueError(f"{path}: missing raw_text header")
        print(path, header)
        populated = Counter()
        examples = {}
        count = 0
        for row in rows:
            if not row:
                continue
            if len(row) != len(header):
                raise ValueError(f"{path}:{rows.line_num}: unexpected column count")
            count += 1
            for index, value in enumerate(row):
                if value.strip():
                    populated[index] += 1
                    examples.setdefault(index, value.strip())
        if not count:
            raise ValueError(f"{path}: no observations")
        for index, name in enumerate(header):
            if name in {
                "observation_time",
                "receipt_time",
                "latitude",
                "longitude",
                "visibility_statute_mi",
                "wind_speed_kt",
                "temp_c",
                "remarks",
                "raw_text",
            }:
                print(f"{name}: {populated[index]}/{count} {examples.get(index, '')!r}")


if __name__ == "__main__":
    if not sys.argv[1:]:
        sys.exit("Usage: python scripts/inspect_awc.py FILE.csv.gz [...]")
    for filename in sys.argv[1:]:
        inspect_snapshot(Path(filename))
