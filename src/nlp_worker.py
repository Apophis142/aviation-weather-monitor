"""Consume PIREP independently and acknowledge only delivered predictions."""

import os
from datetime import UTC, datetime

from confluent_kafka import Consumer, KafkaException, Producer
from dotenv import dotenv_values

from .pirep_grammar import analyze_remarks
from .schemas import EnrichedPirep, Pirep


def enrich(report: Pirep) -> EnrichedPirep:
    fields = report.model_dump()
    fields.update(processed_at=datetime.now(UTC), model_version="lark-v2")
    if not report.remarks:
        return EnrichedPirep(**fields, status="skipped")
    try:
        return EnrichedPirep(**fields, status="ok", **analyze_remarks(report.remarks))
    except Exception:
        # Keep a malformed remark from blocking subsequent reports.
        return EnrichedPirep(**fields, status="error")


def process(consumer, producer, message, *, output_topic="pirep.enriched"):
    if message.error():
        raise KafkaException(message.error())
    report = Pirep.model_validate_json(message.value())
    if message.key() != report.event_id.encode():
        raise ValueError("Kafka key does not match event_id")
    delivery = []
    producer.produce(
        output_topic,
        key=message.key(),
        value=enrich(report).model_dump_json().encode(),
        on_delivery=lambda error, _: delivery.append(error),
    )
    if producer.flush(35) or delivery != [None]:
        raise RuntimeError("PIREP enrichment delivery failed")
    for partition in consumer.commit(message=message, asynchronous=False):
        if partition.error:
            raise KafkaException(partition.error)


def main():
    settings = {**dotenv_values(".env"), **os.environ}
    broker = settings["KAFKA_BOOTSTRAP_SERVERS"]
    producer = Producer(
        {"bootstrap.servers": broker, "enable.idempotence": True, "delivery.timeout.ms": 30000}
    )
    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": "pirep-nlp-lark-v2",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    try:
        consumer.subscribe(["pirep.raw"])
        while True:
            message = consumer.poll(1)
            if message is not None:
                process(consumer, producer, message)
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        raise SystemExit(f"NLP worker stopped ({type(exc).__name__})") from None
