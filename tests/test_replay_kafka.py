"""Opt-in isolated-broker checks for replay delivery, order and partition coverage."""

import json
import os
import re
import subprocess
import sys
from collections import Counter, defaultdict
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

from src.replay import load_events
from src.schemas import Metar

BROKER = os.getenv("TEST_REPLAY_KAFKA")
pytestmark = pytest.mark.skipif(
    not BROKER, reason="set TEST_REPLAY_KAFKA to a local test broker address"
)

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data/replay"


def create_topic(prefix: str) -> str:
    topic = prefix + "metar.raw"
    admin = AdminClient({"bootstrap.servers": BROKER})
    futures = admin.create_topics([NewTopic(topic, num_partitions=6, replication_factor=1)])
    futures[topic].result(timeout=20)
    return topic


def run_replay(filename: str, prefix: str, rate: float) -> str:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "src.replay",
            "--type",
            "metar.raw",
            "--input",
            str(DATA / filename),
            "--rate",
            str(rate),
            "--broker",
            BROKER,
            "--topic-prefix",
            prefix,
        ],
        cwd=ROOT,
        capture_output=True,
        check=True,
        text=True,
        timeout=120,
    )
    # librdkafka may log an idempotent-producer coordinator retry on a fresh broker.
    assert "delivery failed:" not in result.stderr
    return result.stdout


def read_topic(topic: str):
    admin = AdminClient({"bootstrap.servers": BROKER})
    partitions = [TopicPartition(topic, partition) for partition in range(6)]
    futures = admin.list_offsets(
        {partition: OffsetSpec.latest() for partition in partitions}, request_timeout=10
    )
    ends = {partition.partition: future.result().offset for partition, future in futures.items()}

    config = {
        "bootstrap.servers": BROKER,
        "group.id": f"replay-reader-{uuid4().hex}",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "earliest",
    }
    records = []
    finished = set()
    deadline = monotonic() + 60
    with closing(Consumer(config)) as consumer:
        consumer.assign([TopicPartition(topic, partition, 0) for partition in range(6)])
        while len(finished) < 6:
            assert monotonic() < deadline, (topic, ends, finished, len(records))
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                assert message.error().code() == KafkaError._PARTITION_EOF, message.error()
                if message.offset() >= ends[message.partition()]:
                    finished.add(message.partition())
                continue
            records.append(message)
    return records


def decode(topic: str, messages):
    decoded = []
    for message in messages:
        payload = json.loads(message.value())
        assert payload["event_time"].endswith("Z")
        assert payload["ingested_at"].endswith("Z")
        event = Metar.model_validate_json(message.value(), strict=True)
        assert message.topic() == topic
        assert message.key() == event.airport_id.encode()
        decoded.append((message.partition(), event))
    return decoded


def grouped(decoded):
    result = defaultdict(list)
    for partition, event in decoded:
        result[partition].append(event)
    return result


def test_replay_baseline_duplicates_and_late_cases():
    prefix = f"test-replay-{uuid4().hex}-baseline-"
    baseline_topic = create_topic(prefix)
    started = datetime.now(UTC)
    output = run_replay("metar.baseline.jsonl", prefix, 80)
    finished = datetime.now(UTC)

    assert "events=67 delivered=67 failed=0" in output
    assert "target_rate=80.00/s" in output
    match = re.search(r"achieved_rate=([0-9.]+)/s", output)
    assert match, output
    achieved = float(match.group(1))
    assert 55 <= achieved <= 90, (achieved, output)

    baseline = load_events(DATA / "metar.baseline.jsonl", "metar.raw")
    decoded = decode(baseline_topic, read_topic(baseline_topic))
    assert len(decoded) == 67
    assert all(
        started - timedelta(seconds=2) <= event.ingested_at <= finished + timedelta(seconds=2)
        for _, event in decoded
    )
    assert all(event.ingested_at != baseline[0].ingested_at for _, event in decoded)

    mapping = {}
    for partition, event in decoded:
        assert mapping.setdefault(event.airport_id, partition) == partition
    assert set(mapping) == {event.airport_id for event in baseline}
    assert set(mapping.values()) == set(range(6))
    print(f"partition mapping: {dict(sorted(mapping.items()))}", flush=True)

    expected = defaultdict(list)
    for event in baseline:
        expected[mapping[event.airport_id]].append((event.event_id, event.event_time))
    actual = defaultdict(list)
    for partition, event in decoded:
        actual[partition].append((event.event_id, event.event_time))
    assert dict(actual) == dict(expected)

    repeat_prefix = f"test-replay-{uuid4().hex}-repeat-"
    repeat_topic = create_topic(repeat_prefix)
    repeat_output = run_replay("metar.baseline.jsonl", repeat_prefix, 200)
    assert "events=67 delivered=67 failed=0" in repeat_output
    repeat_decoded = decode(repeat_topic, read_topic(repeat_topic))
    repeat_mapping = {}
    repeat_actual = defaultdict(list)
    for partition, event in repeat_decoded:
        assert repeat_mapping.setdefault(event.airport_id, partition) == partition
        repeat_actual[partition].append((event.event_id, event.event_time))
    assert repeat_mapping == mapping
    assert dict(repeat_actual) == dict(actual)

    duplicate_prefix = f"test-replay-{uuid4().hex}-duplicates-"
    duplicate_topic = create_topic(duplicate_prefix)
    output = run_replay("metar.duplicates.jsonl", duplicate_prefix, 500)
    assert "events=79 delivered=79 failed=0" in output
    duplicate_source = load_events(DATA / "metar.duplicates.jsonl", "metar.raw")
    duplicate_decoded = decode(duplicate_topic, read_topic(duplicate_topic))
    assert len(duplicate_decoded) == 79
    expected_duplicates = defaultdict(list)
    for event in duplicate_source:
        expected_duplicates[mapping[event.airport_id]].append((event.event_id, event.event_time))
    actual_duplicates = defaultdict(list)
    for partition, event in duplicate_decoded:
        actual_duplicates[partition].append((event.event_id, event.event_time))
    assert dict(actual_duplicates) == dict(expected_duplicates)
    counts = Counter(event.event_id for _, event in duplicate_decoded)
    assert len(counts) == 67
    assert sum(count - 1 for count in counts.values()) == 12

    late_prefix = f"test-replay-{uuid4().hex}-late-"
    late_topic = create_topic(late_prefix)
    output = run_replay("metar.late.jsonl", late_prefix, 500)
    assert "events=18 delivered=18 failed=0" in output
    late_source = load_events(DATA / "metar.late.jsonl", "metar.raw")
    late_decoded = decode(late_topic, read_topic(late_topic))
    assert len(late_decoded) == 18
    expected_late = defaultdict(list)
    for event in late_source:
        expected_late[mapping[event.airport_id]].append((event.event_id, event.event_time))
    actual_late = defaultdict(list)
    for partition, event in late_decoded:
        actual_late[partition].append((event.event_id, event.event_time))
    assert dict(actual_late) == dict(expected_late)

    by_partition = grouped(late_decoded)
    for airport, partition in mapping.items():
        events = by_partition[partition]
        assert len(events) == 3 and all(event.airport_id == airport for event in events)
        opening, closing, late = events
        window_start = opening.event_time.replace(minute=0, second=0, microsecond=0)
        assert closing.event_time >= window_start + timedelta(hours=1, minutes=10)
        assert window_start <= late.event_time < window_start + timedelta(hours=1)
        assert opening.event_time < late.event_time < closing.event_time
