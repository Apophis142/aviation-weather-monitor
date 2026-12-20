"""Poll AWC and publish normalized observations to Kafka."""

import argparse
import logging
import os
import sqlite3
import time
import zlib
from contextlib import closing
from pathlib import Path

import httpx
from confluent_kafka import KafkaException, Producer
from dotenv import load_dotenv

from .awc import FEEDS, awc_client, fetch
from .normalize import kafka_message

LOG = logging.getLogger(__name__)


def open_state(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE IF NOT EXISTS sent (id TEXT PRIMARY KEY, confirmed INTEGER NOT NULL)")
    return db


def publish(producer, db, events, timeout_ms=30000):
    """Checkpoint only acknowledged IDs, including partial successes."""
    with db:
        db.execute("DELETE FROM sent WHERE confirmed < unixepoch() - 86400")
    seen = {row[0] for row in db.execute("SELECT id FROM sent")}
    confirmed = []
    failures = []

    def callback(event_id, error, message):
        if error is None:
            confirmed.append((event_id,))
        else:
            failures.append(error)

    queued = 0
    try:
        for event in events:
            if event.event_id in seen:
                continue
            topic, key, payload = kafka_message(event)
            producer.poll(0)
            producer.produce(
                topic,
                key=key.encode(),
                value=payload.encode(),
                on_delivery=lambda err, msg, eid=event.event_id: callback(eid, err, msg),
            )
            seen.add(event.event_id)
            queued += 1
    finally:
        remaining = producer.flush(timeout_ms / 1000 + 5)
        with db:
            db.executemany("INSERT OR IGNORE INTO sent VALUES (?, unixepoch())", confirmed)
    if failures or remaining or len(confirmed) != queued:
        reason = failures[0] if failures else "delivery timeout"
        raise RuntimeError(f"Kafka confirmed {len(confirmed)}/{queued}: {reason}")
    return len(confirmed)


def poll_once(client, producer, db, timeout_ms=30000):
    ok = True
    for feed in FEEDS:
        try:
            events, _ = fetch(client, feed)
            sent = publish(producer, db, events, timeout_ms)
            LOG.info(
                "%s: received=%d delivered=%d skipped=%d",
                feed,
                len(events),
                sent,
                len(events) - sent,
            )
        except (httpx.ProxyError, httpx.ConnectError, httpx.ConnectTimeout) as exc:
            raise SystemExit(f"AWC connection failed via local proxy: {exc}") from exc
        except (
            httpx.HTTPError,
            ValueError,
            OSError,
            EOFError,
            zlib.error,
            KafkaException,
            RuntimeError,
        ) as exc:
            LOG.error("%s: %s", feed, exc)
            ok = False
    return ok


def main():
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument(
        "--interval",
        type=int,
        default=os.getenv("PRODUCER_INTERVAL_SECONDS", "60"),
        help="seconds between polls",
    )
    parser.add_argument(
        "--state",
        type=Path,
        default=os.getenv("PRODUCER_STATE_PATH", "data/local/producer.sqlite3"),
    )
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("--interval must be positive")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    timeout_ms = int(os.getenv("KAFKA_MESSAGE_TIMEOUT_MS", "30000"))
    if timeout_ms <= 0 or not os.getenv("KAFKA_BOOTSTRAP_SERVERS"):
        parser.error("Set KAFKA_BOOTSTRAP_SERVERS and a positive KAFKA_MESSAGE_TIMEOUT_MS")
    with awc_client() as client, closing(open_state(args.state)) as db:
        producer = Producer(
            {
                "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                "enable.idempotence": True,
                "message.timeout.ms": timeout_ms,
            }
        )
        try:
            while True:
                ok = poll_once(client, producer, db, timeout_ms)
                if args.once:
                    return 0 if ok else 1
                time.sleep(args.interval)
        except KeyboardInterrupt:
            LOG.info("Polling stopped")


if __name__ == "__main__":
    raise SystemExit(main())
