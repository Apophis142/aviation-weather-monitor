"""Persist METAR and raw PIREP events independently of the NLP worker."""

import os

import psycopg
from confluent_kafka import Consumer, KafkaException
from dotenv import dotenv_values
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from . import airports
from .schemas import INPUTS, EnrichedPirep, Metar, MetarAlert, MetarStats, Pirep

TOPICS = {
    **INPUTS,
    "pirep.enriched": (EnrichedPirep, "event_id"),
    "metar.stats": (MetarStats, "airport_id"),
    "metar.alerts": (MetarAlert, "airport_id"),
}


def connect():
    settings = {**dotenv_values(".env"), **os.environ}
    return psycopg.connect(
        host=settings["POSTGRES_HOST"],
        port=int(settings["POSTGRES_PORT"]),
        dbname=settings["POSTGRES_DB"],
        user=settings["POSTGRES_USER"],
        password=settings["POSTGRES_PASSWORD"],
        connect_timeout=5,
        autocommit=True,
    )


def initialize(db):
    with db.transaction():
        airports.import_csv(db, airports.DEFAULT_PATH, only_if_empty=True)
        db.execute("""
            CREATE TABLE IF NOT EXISTS pirep_enriched (
                event_id text PRIMARY KEY,
                processed_at timestamptz NOT NULL,
                status text NOT NULL,
                payload jsonb NOT NULL
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS pirep_raw (
                event_id text PRIMARY KEY,
                event_time timestamptz NOT NULL,
                payload jsonb NOT NULL
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS pirep_raw_time ON pirep_raw(event_time, event_id)")

        db.execute("""
            CREATE TABLE IF NOT EXISTS metar_raw (
                event_id text PRIMARY KEY, airport_id text NOT NULL,
                event_time timestamptz NOT NULL, ingested_at timestamptz NOT NULL,
                payload jsonb NOT NULL
            )
        """)
        db.execute("""CREATE INDEX IF NOT EXISTS metar_latest ON metar_raw
                      (airport_id, event_time DESC, ingested_at DESC, event_id DESC)""")
        db.execute("CREATE INDEX IF NOT EXISTS metar_raw_time ON metar_raw(event_time)")
        db.execute("""
            CREATE TABLE IF NOT EXISTS metar_stats (
                airport_id text NOT NULL, window_start timestamptz NOT NULL,
                processed_at timestamptz NOT NULL, is_final boolean NOT NULL,
                payload jsonb NOT NULL, PRIMARY KEY (airport_id, window_start)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS metar_alerts (
                event_id text NOT NULL, rule text NOT NULL, airport_id text NOT NULL,
                event_time timestamptz NOT NULL, payload jsonb NOT NULL,
                PRIMARY KEY (event_id, rule)
            )
        """)
        db.execute("""CREATE INDEX IF NOT EXISTS metar_alerts_time ON metar_alerts
                      (event_time DESC, airport_id, rule)""")


def store(db, event):
    payload = Jsonb(event.model_dump(mode="json"))
    if isinstance(event, EnrichedPirep):
        db.execute(
            """INSERT INTO pirep_enriched (event_id, processed_at, status, payload)
               VALUES (%s, %s, %s, %s)
               ON CONFLICT (event_id) DO UPDATE SET
                 processed_at = excluded.processed_at, status = excluded.status,
                 payload = excluded.payload
               WHERE (excluded.status = 'ok' AND pirep_enriched.status <> 'ok')
                  OR (excluded.processed_at > pirep_enriched.processed_at
                      AND (excluded.status = 'ok' OR pirep_enriched.status <> 'ok'))""",
            (event.event_id, event.processed_at, event.status, payload),
        )
    elif isinstance(event, Pirep):
        db.execute(
            """INSERT INTO pirep_raw (event_id, event_time, payload) VALUES (%s, %s, %s)
               ON CONFLICT (event_id) DO NOTHING""",
            (event.event_id, event.event_time, payload),
        )
    elif isinstance(event, Metar):
        db.execute(
            """INSERT INTO metar_raw (event_id, airport_id, event_time, ingested_at, payload)
               VALUES (%s, %s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING""",
            (event.event_id, event.airport_id, event.event_time, event.ingested_at, payload),
        )
    elif isinstance(event, MetarAlert):
        db.execute(
            """INSERT INTO metar_alerts (event_id, rule, airport_id, event_time, payload)
               VALUES (%s, %s, %s, %s, %s) ON CONFLICT (event_id, rule) DO NOTHING""",
            (event.event_id, event.rule, event.airport_id, event.event_time, payload),
        )
    elif isinstance(event, MetarStats):
        db.execute(
            """INSERT INTO metar_stats (airport_id, window_start, processed_at, is_final, payload)
               VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (airport_id, window_start) DO UPDATE SET
                 processed_at = excluded.processed_at,
                 is_final = excluded.is_final,
                 payload = excluded.payload
               WHERE (excluded.processed_at > metar_stats.processed_at
                      OR (excluded.processed_at = metar_stats.processed_at
                          AND excluded.is_final AND NOT metar_stats.is_final))
                 AND (NOT metar_stats.is_final OR excluded.is_final)""",
            (event.airport_id, event.window_start, event.processed_at, event.is_final, payload),
        )
    else:
        raise TypeError("Unsupported event type")


def persist(db, consumer, message):
    """Commit this partition's offset only after the PostgreSQL transaction succeeds."""
    if message.error():
        raise KafkaException(message.error())
    model, key = TOPICS[message.topic()]
    event = model.model_validate_json(message.value())
    if message.key() != getattr(event, key).encode():
        raise ValueError(f"Kafka key does not match {key}")
    with db.transaction():
        store(db, event)
    for partition in consumer.commit(message=message, asynchronous=False):
        if partition.error:
            raise KafkaException(partition.error)


def read_reports(db, start, end):
    rows = db.execute(
        """SELECT r.payload, e.payload FROM pirep_raw r
           LEFT JOIN pirep_enriched e USING (event_id)
           WHERE r.event_time >= %s AND r.event_time < %s
           ORDER BY r.event_time DESC, r.event_id DESC""",
        (start, end),
    )
    return [dict(Pirep.model_validate(raw).model_dump(), nlp=nlp) for raw, nlp in rows]


def read_latest(db, start, end):
    # A showcase run has its own ID prefix. Select the most recently ingested
    # source before choosing each station's latest observation by event time.
    rows = db.execute(
        """WITH latest_source AS (
               SELECT CASE WHEN starts_with(event_id, 'showcase-')
                           THEN split_part(event_id, '-', 2) END AS run_id
               FROM metar_raw
               WHERE event_time >= %s AND event_time < %s
               ORDER BY ingested_at DESC, event_id DESC LIMIT 1
           )
           SELECT DISTINCT ON (airport_id) payload FROM metar_raw CROSS JOIN latest_source
           WHERE event_time >= %s AND event_time < %s
             AND CASE WHEN run_id IS NULL THEN NOT starts_with(event_id, 'showcase-')
                      ELSE starts_with(event_id, 'showcase-' || run_id || '-') END
           ORDER BY airport_id, event_time DESC, ingested_at DESC, event_id DESC""",
        (start, end, start, end),
    )
    return [Metar.model_validate(payload).model_dump() for (payload,) in rows]


def read_stats(db, airport_id, start, end):
    rows = db.execute(
        """SELECT payload FROM metar_stats
           WHERE airport_id = %s AND window_start >= %s AND window_start < %s
           ORDER BY window_start""",
        (airport_id, start, end),
    )
    return [MetarStats.model_validate(payload).model_dump() for (payload,) in rows]


def read_alerts(db, start, end, airport_id=None, rule=None):
    rows = db.execute(
        """SELECT payload FROM metar_alerts
           WHERE event_time >= %s AND event_time < %s
             AND (%s::text IS NULL OR airport_id = %s)
             AND (%s::text IS NULL OR rule = %s)
           ORDER BY event_time DESC, event_id DESC, rule""",
        (start, end, airport_id, airport_id, rule, rule),
    )
    return [MetarAlert.model_validate(payload).model_dump() for (payload,) in rows]


def main():
    settings = {**dotenv_values(".env"), **os.environ}
    with connect() as db:
        initialize(db)
        consumer = Consumer(
            {
                "bootstrap.servers": settings["KAFKA_BOOTSTRAP_SERVERS"],
                "group.id": "db-sink-pirep-raw-v1",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
            }
        )
        try:
            consumer.subscribe(list(TOPICS))
            while True:
                message = consumer.poll(1)
                if message is not None:
                    persist(db, consumer, message)
        finally:
            consumer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
    except (ValidationError, ValueError, KeyError, TypeError, psycopg.Error, KafkaException) as exc:
        raise SystemExit(
            f"Weather sink stopped ({type(exc).__name__}). Check input and services."
        ) from None
