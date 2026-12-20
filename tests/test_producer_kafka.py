"""Opt-in integration test. Publishes one observation to each local raw topic."""

import os
from contextlib import closing
from pathlib import Path

import httpx
import pytest
from confluent_kafka import Consumer, Producer, TopicPartition

from src.awc import FEEDS, fetch
from src.normalize import kafka_message
from src.producer import open_state, publish


@pytest.mark.skipif(
    "AWC_CAPTURE" not in os.environ, reason="requires local Kafka and saved AWC responses"
)
def test_local_kafka(tmp_path):
    capture = Path(os.environ["AWC_CAPTURE"])
    broker = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    offsets = []

    class RecordingProducer(Producer):
        def produce(self, topic, key, value, on_delivery):
            def record(error, message):
                if error is None:
                    offsets.append(TopicPartition(topic, message.partition(), message.offset()))
                on_delivery(error, message)

            super().produce(topic, key=key, value=value, on_delivery=record)

    def respond(request):
        name = request.url.path.split("/")[-1].split(".")[0]
        return httpx.Response(200, content=(capture / f"{name}.body").read_bytes())

    producer = RecordingProducer(
        {"bootstrap.servers": broker, "enable.idempotence": True, "message.timeout.ms": 30000}
    )
    with httpx.Client(
        base_url="https://awc.invalid/cache/", transport=httpx.MockTransport(respond)
    ) as client:
        events = [fetch(client, feed)[0][0] for feed in FEEDS]
    for expected in [2, 0]:
        with closing(open_state(tmp_path / "ids.db")) as db:
            assert publish(producer, db, events) == expected
    assert len(offsets) == 2
    expected_messages = {kafka_message(event) for event in events}
    with closing(
        Consumer(
            {"bootstrap.servers": broker, "group.id": "producer-check", "enable.auto.commit": False}
        )
    ) as consumer:
        consumer.assign(offsets)
        for _ in offsets:
            msg = consumer.poll(10)
            assert msg is not None and not msg.error()
            expected_messages.remove((msg.topic(), msg.key().decode(), msg.value().decode()))
    assert not expected_messages
