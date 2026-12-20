"""Check real Kafka and PostgreSQL connectivity without touching application data."""

import json
import os
import time
from uuid import uuid4

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition


def check_kafka() -> None:
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = "smoke.test"
    token = uuid4().hex
    payload = json.dumps({"event_id": token, "type": "smoke"}).encode()
    delivered = []

    def on_delivery(error, message):
        delivered.append((error, message))

    producer = Producer({"bootstrap.servers": broker, "message.timeout.ms": 15000})
    producer.produce(topic, key=token.encode(), value=payload, on_delivery=on_delivery)
    if producer.flush(20) or not delivered:
        raise RuntimeError("Kafka delivery timed out")
    error, sent = delivered[0]
    if error is not None:
        raise RuntimeError(f"Kafka delivery failed: {error}")

    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": f"smoke-{token}",
            "enable.auto.commit": False,
        }
    )
    try:
        consumer.assign([TopicPartition(topic, sent.partition(), sent.offset())])
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(f"Kafka consume failed: {message.error()}")
            if message.value() == payload:
                print("OK: Kafka publish + consume")
                return
        raise RuntimeError("Kafka test message not received")
    finally:
        consumer.close()


def check_postgres() -> None:
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "aviation"),
        user=os.getenv("POSTGRES_USER", "aviation"),
        password=os.getenv("POSTGRES_PASSWORD", "aviation_dev"),
        connect_timeout=10,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE smoke_check (value integer)")
            cursor.execute("INSERT INTO smoke_check VALUES (42)")
            cursor.execute("SELECT value FROM smoke_check")
            if cursor.fetchone() != (42,):
                raise RuntimeError("PostgreSQL read/write verification failed")
    print("OK: PostgreSQL write + read")


if __name__ == "__main__":
    check_kafka()
    check_postgres()
    print("OK: infrastructure smoke test passed")
