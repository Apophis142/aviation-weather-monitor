"""Fetch one live AWC snapshot per feed. No Kafka writes."""

import csv
import gzip
import io
import os
from datetime import UTC, datetime

import httpx
from dotenv import load_dotenv

from .normalize import normalize, unique_header

FEEDS = {
    "metar": "metars.cache.csv.gz",
    "aircraft": "aircraftreports.cache.csv.gz",
}
COMMON = {"raw_text", "observation_time", "latitude", "longitude"}
REQUIRED = {
    "metar": COMMON
    | {"station_id", "temp_c", "wind_speed_kt", "wind_gust_kt", "visibility_statute_mi"},
    "aircraft": COMMON | {"report_type"},
}


def awc_client() -> httpx.Client:
    proxy = os.getenv("AWC_PROXY_URL", "").strip()
    if not proxy:
        raise SystemExit("Set AWC_PROXY_URL in .env before requesting live data")
    base = os.getenv("AWC_BASE_URL", "").strip()
    if not base.startswith("https://"):
        raise SystemExit("Set AWC_BASE_URL to an HTTPS endpoint")
    return httpx.Client(
        base_url=base,
        proxy=proxy,
        trust_env=False,
        timeout=float(os.getenv("AWC_TIMEOUT_SECONDS", "30")),
    )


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
    header = unique_header(header)
    for row in reader:
        if not row:
            continue
        records += 1
        # AWC sometimes leaves commas unquoted in the final PIREP remarks.
        if (
            feed == "aircraft"
            and len(row) > len(header)
            and header[-2:] == ["report_type", "raw_text"]
            and row[len(header) - 2] == "PIREP"
        ):
            start = len(header) - 1
            row[start:] = [",".join(row[start:])]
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
    load_dotenv()
    with awc_client() as client:
        for feed in FEEDS:
            _, stats = fetch(client, feed)
            print(feed, stats)
