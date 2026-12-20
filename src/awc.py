"""Fetch one live AWC snapshot per feed. No Kafka writes."""

import csv
import gzip
import io
from datetime import UTC, datetime

import httpx

from .normalize import normalize

FEEDS = {
    "metar": "https://aviationweather.gov/data/cache/metars.cache.csv.gz",
    "aircraft": "https://aviationweather.gov/data/cache/aircraftreports.cache.csv.gz",
}
COMMON = {"raw_text", "observation_time", "latitude", "longitude"}
REQUIRED = {
    "metar": COMMON
    | {"station_id", "temp_c", "wind_speed_kt", "wind_gust_kt", "visibility_statute_mi"},
    "aircraft": COMMON | {"report_type"},
}


def fetch(client: httpx.Client, feed: str):
    """HTTPX decodes HTTP Content-Encoding before we inspect the file bytes."""
    response = client.get(
        FEEDS[feed], headers={"Accept-Encoding": "identity"}, follow_redirects=False
    )
    response.raise_for_status()
    received = datetime.now(UTC)
    body = response.content
    compressed = body.startswith(b"\x1f\x8b")
    if compressed:
        body = gzip.decompress(body)
    reader = csv.reader(io.StringIO(body.decode("utf-8-sig"), newline=""))
    header = next((row for row in reader if "raw_text" in row), [])
    missing = REQUIRED[feed].difference(header)
    if missing:
        raise ValueError(f"{feed}: missing CSV columns {sorted(missing)}")
    records = 0
    events = []
    for row in reader:
        if not row:
            continue
        records += 1
        event = normalize(dict(zip(header, row, strict=True)), received)
        if event is not None:
            events.append(event)
    if not records:
        raise ValueError(f"{feed}: empty snapshot")
    return events, {
        "status": response.status_code,
        "content_type": response.headers.get("content-type"),
        "content_encoding": response.headers.get("content-encoding"),
        "file": "gzip" if compressed else "csv",
        "rows": records,
        "events": len(events),
    }


if __name__ == "__main__":
    with httpx.Client(proxy="http://127.0.0.1:18888", trust_env=False, timeout=30) as client:
        for feed in FEEDS:
            _, stats = fetch(client, feed)
            print(feed, stats)
