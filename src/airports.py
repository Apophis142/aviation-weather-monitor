"""Load our local OurAirports snapshot and match unambiguous METAR station IDs."""

import argparse
import csv
from pathlib import Path

DEFAULT_PATH = Path(__file__).resolve().parents[1] / "data" / "airports.csv"
FIELDS = (
    "id",
    "ident",
    "type",
    "name",
    "municipality",
    "iso_country",
    "icao_code",
    "iata_code",
    "gps_code",
    "latitude_deg",
    "longitude_deg",
    "elevation_ft",
)


def initialize(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS airports (
            id bigint PRIMARY KEY, ident text NOT NULL, type text NOT NULL, name text NOT NULL,
            municipality text, iso_country text, icao_code text, iata_code text, gps_code text,
            latitude_deg double precision NOT NULL CHECK (latitude_deg BETWEEN -90 AND 90),
            longitude_deg double precision NOT NULL CHECK (longitude_deg BETWEEN -180 AND 180),
            elevation_ft integer
        )
    """)
    db.execute("CREATE INDEX IF NOT EXISTS airports_icao ON airports(icao_code)")
    db.execute("CREATE INDEX IF NOT EXISTS airports_gps ON airports(gps_code)")
    db.execute("CREATE INDEX IF NOT EXISTS airports_ident ON airports(ident)")


def import_csv(db, path, *, only_if_empty=False):
    """Serialize the initial load with other writers, preserving existing catalogues."""
    with db.transaction():
        initialize(db)
        db.execute("LOCK TABLE airports IN SHARE ROW EXCLUSIVE MODE")
        if only_if_empty and db.execute("SELECT 1 FROM airports LIMIT 1").fetchone():
            return 0
        with path.open(encoding="utf-8-sig", newline="") as stream:
            count = _stage_csv(db, stream)
        if not only_if_empty:
            db.execute("DELETE FROM airports")
        db.execute("INSERT INTO airports SELECT * FROM incoming_airports")
    return count


def _stage_csv(db, stream):
    reader = csv.DictReader(stream, strict=True)
    if not set(FIELDS).issubset(reader.fieldnames or []):
        raise ValueError("Missing OurAirports columns")
    db.execute("CREATE TEMP TABLE incoming_airports (LIKE airports INCLUDING ALL) ON COMMIT DROP")
    count = 0
    with db.cursor() as cursor, cursor.copy("COPY incoming_airports FROM STDIN") as copy:
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f"Invalid record on line {reader.line_num}")
            copy.write_row([row[key].strip() or None for key in FIELDS])
            count += 1
    if not count:
        raise ValueError("Empty airport catalogue")
    return count


def lookup(db, codes):
    if not codes:
        return {}
    # Multiple aliases of the same airport are one match. Never guess between IDs.
    rows = db.execute(
        """
        WITH candidates AS (
            SELECT icao_code AS code, id FROM airports WHERE icao_code = ANY(%s)
            UNION SELECT gps_code, id FROM airports WHERE gps_code = ANY(%s)
            UNION SELECT ident, id FROM airports WHERE ident = ANY(%s)
        ), matches AS (
            SELECT code, min(id) AS id FROM candidates GROUP BY code HAVING count(*) = 1
        )
        SELECT code, name, municipality, iso_country, iata_code, elevation_ft,
               latitude_deg, longitude_deg
        FROM matches JOIN airports USING (id)
    """,
        (codes, codes, codes),
    )
    return {
        code: dict(
            name=name, city=city, country=country, iata=iata, elevation=elevation, lat=lat, lon=lon
        )
        for code, name, city, country, iata, elevation, lat, lon in rows
    }


if __name__ == "__main__":
    from .db_sink import connect

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", nargs="?", type=Path, default=DEFAULT_PATH)
    with connect() as db:
        print("OurAirports:", import_csv(db, parser.parse_args().path))
