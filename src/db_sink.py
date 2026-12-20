"""Store raw pilot reports without waiting for the optional NLP worker."""

import os

import psycopg
from confluent_kafka import Consumer, KafkaException
from dotenv import dotenv_values
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from .schemas import Pirep

TOPIC = "pirep.raw"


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
        db.execute("""
            CREATE TABLE IF NOT EXISTS pirep_raw (
                event_id text PRIMARY KEY,
                event_time timestamptz NOT NULL,
                payload jsonb NOT NULL
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS pirep_raw_time ON pirep_raw(event_time, event_id)")


def persist(db, consumer, message):
    """Commit this partition's offset only after the PostgreSQL transaction succeeds."""
    if message.error():
        raise KafkaException(message.error())
    report = Pirep.model_validate_json(message.value())
    if message.key() != report.event_id.encode():
        raise ValueError("PIREP key does not match event_id")
    with db.transaction():
        db.execute(
            """INSERT INTO pirep_raw (event_id, event_time, payload) VALUES (%s, %s, %s)
               ON CONFLICT (event_id) DO NOTHING""",
            (report.event_id, report.event_time, Jsonb(report.model_dump(mode="json"))),
        )
    for partition in consumer.commit(message=message, asynchronous=False):
        if partition.error:
            raise KafkaException(partition.error)


def read_reports(db, start, end):
    rows = db.execute(
        """SELECT payload FROM pirep_raw
           WHERE event_time >= %s AND event_time < %s
           ORDER BY event_time DESC, event_id DESC""",
        (start, end),
    )
    return [Pirep.model_validate(payload).model_dump() for (payload,) in rows]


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
            consumer.subscribe([TOPIC])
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
            f"PIREP sink stopped ({type(exc).__name__}). Check input and services."
        ) from None
