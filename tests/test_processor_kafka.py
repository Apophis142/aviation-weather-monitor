"""Run the real entry point with private topics, groups and state on a test broker."""

import json
import os
import signal
import subprocess
import sys
from collections import defaultdict
from contextlib import closing, contextmanager
from itertools import pairwise
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest
from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    IsolationLevel,
    KafkaError,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec
from quixstreams.state.metadata import CHANGELOG_TTL_STAMPED_HEADER
from quixstreams.state.rocksdb.ttl_codec import decode_ttl_value

from src.schemas import MetarAlert, MetarStats

BROKER = os.getenv("TEST_METAR_KAFKA")
pytestmark = pytest.mark.skipif(
    not BROKER, reason="set TEST_METAR_KAFKA to a local test broker address"
)
SAMPLE = Path(__file__).resolve().parents[1] / "data/samples/metar.raw.jsonl"
FIRST, SECOND, QUIET = map(json.loads, SAMPLE.read_text().splitlines())


def event(airport, event_id, time, **changes):
    return QUIET | dict(
        event_id=event_id, airport_id=airport, event_time=f"2026-12-12T{time}Z", **changes
    )


# Only the child under test intercepts the checkpoint. Quix has flushed both outputs
# and changelogs here. Kill just before Kafka commit, or just after it, before local flush.
CRASH_AT_COMMIT = """
import os, signal, sys
from quixstreams.internal_producer import InternalProducer
from src.processor.__main__ import main

commit = InternalProducer.commit_transaction

def crash(self, positions, *args, **kwargs):
    target = any(tp.topic.endswith("metar.raw") and tp.offset == 7 for tp in positions)
    if target and sys.argv[1] == "before":
        os.kill(os.getpid(), signal.SIGKILL)
    commit(self, positions, *args, **kwargs)
    if target:
        os.kill(os.getpid(), signal.SIGKILL)

InternalProducer.commit_transaction = crash
main()
"""


class KafkaRun:
    def __init__(self, path):
        self.prefix = f"test-{uuid4().hex}-"
        self.group = self.prefix + "processor"
        self.log = path / "processor.log"
        self.state = path / "state"
        self.raw, self.stats, self.alerts = (
            self.prefix + "metar." + name for name in ("raw", "stats", "alerts")
        )
        config = {"bootstrap.servers": BROKER}
        self.admin = AdminClient(config)
        topics = [NewTopic(t, 6, 1) for t in (self.raw, self.stats, self.alerts)]
        for future in self.admin.create_topics(topics).values():
            future.result(timeout=20)
        self.producer = Producer({**config, "enable.idempotence": True})

    @contextmanager
    def running(self, crash=None):
        env = dict(
            os.environ,
            KAFKA_BOOTSTRAP_SERVERS=BROKER,
            PROCESSOR_GROUP=self.group,
            PROCESSOR_TOPIC_PREFIX=self.prefix,
            PROCESSOR_STATE_DIR=str(self.state),
        )
        args = ["-c", CRASH_AT_COMMIT, crash] if crash else ["-m", "src.processor"]
        with self.log.open("a") as stream:
            self.process = subprocess.Popen(
                [sys.executable, *args], env=env, stdout=stream, stderr=stream
            )
            try:
                yield
                if crash:
                    assert self.process.wait(timeout=30) == -signal.SIGKILL, self.log.read_text()
                else:
                    self.process.terminate()
                    assert self.process.wait(timeout=20) == 0, self.log.read_text()
            finally:
                if self.process.poll() is None:
                    self.process.kill()
                    self.process.wait()

    def send(self, partition, *events, key=None):
        for row in events:
            self.producer.produce(
                self.raw,
                partition=partition,
                key=key or row["airport_id"].encode(),
                value=json.dumps(row).encode(),
            )
        assert self.producer.flush(10) == 0

    def offset(self):
        request = ConsumerGroupTopicPartitions(self.group, [TopicPartition(self.raw, 0)])
        result = self.admin.list_consumer_group_offsets(
            [request], require_stable=True, request_timeout=10
        )
        (partition,) = result[self.group].result().topic_partitions
        assert not partition.error
        return partition.offset

    def wait_offset(self, expected):
        # After SIGKILL the broker may first have to expire the previous session/transaction.
        deadline = monotonic() + 150
        while self.offset() != expected:
            assert self.process.poll() is None and monotonic() < deadline, self.log.read_text()
            sleep(0.25)

    def read(self, count=None, *, isolation="read_committed", changelog=False):
        if changelog:
            partitions = [TopicPartition(f"changelog__{self.group}--{self.raw}--default", 0, 0)]
        else:
            partitions = [
                TopicPartition(t, p, 0) for t in (self.stats, self.alerts) for p in range(6)
            ]
        config = {
            "bootstrap.servers": BROKER,
            "group.id": self.prefix + "reader",
            "enable.auto.commit": False,
            "isolation.level": isolation,
            "enable.partition.eof": True,
        }
        # A read_committed EOF can still be behind a killed producer's pending
        # transaction. After shutdown, read up to the broker's physical end.
        ends = {}
        if count is None:
            futures = self.admin.list_offsets(
                {tp: OffsetSpec.latest() for tp in partitions},
                isolation_level=IsolationLevel.READ_UNCOMMITTED,
                request_timeout=10,
            )
            ends = {(tp.topic, tp.partition): f.result().offset for tp, f in futures.items()}
        with closing(Consumer(config)) as reader:
            reader.assign(partitions)
            records = []
            finished = set()
            deadline = monotonic() + 120
            while True:
                if count is not None:
                    if len(records) == count:
                        return records
                    assert self.process.poll() is None, self.log.read_text()
                elif len(finished) == len(partitions):
                    return records
                assert monotonic() < deadline, (records, self.log.read_text())
                msg = reader.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    assert msg.error().code() == KafkaError._PARTITION_EOF, msg.error()
                    key = msg.topic(), msg.partition()
                    if count is None and msg.offset() >= ends[key]:
                        finished.add(key)
                    continue
                if changelog:
                    records.append(msg)
                else:
                    model = MetarStats if msg.topic() == self.stats else MetarAlert
                    payload = json.loads(msg.value())
                    assert all(
                        v.endswith("Z")
                        for k, v in payload.items()
                        if k in {"window_start", "window_end", "processed_at", "event_time"}
                    )
                    result = model.model_validate_json(msg.value(), strict=True)
                    assert msg.key() == result.airport_id.encode()
                    records.append(result)

    def counters(self):
        counters = {}
        for msg in self.read(changelog=True):
            if msg.key() not in (b'"duplicate_count"', b'"late_count"'):
                continue
            value = msg.value()
            if dict(msg.headers()).get(CHANGELOG_TTL_STAMPED_HEADER):
                _, value = decode_ttl_value(value)
            counters[json.loads(msg.key())] = json.loads(value)
        return counters


def test_processor_kafka(tmp_path):
    run = KafkaRun(tmp_path)
    with run.running():
        run.send(0, FIRST)
        run.send(1, event("LFPG", "other", "20:15:00"))
        run.producer.produce(run.raw, partition=0, key=b"EHAM", value=b"{")
        run.send(0, event("EHAM", "bad-key", "23:00:00", wx_string="FG"), key=b"wrong")
        run.send(0, event("EDDF", "before", "21:09:59.999999"), SECOND)
        before = run.read(count=6)
        assert all(not row.is_final for row in before if isinstance(row, MetarStats))
        assert any(isinstance(row, MetarStats) and row.observation_count == 2 for row in before)

        run.send(0, event("EDDF", "boundary", "21:10:00"))
        boundary = run.read(count=8)
        finals = [s for s in boundary if isinstance(s, MetarStats) and s.is_final]
        assert [s.airport_id for s in finals] == ["EHAM"]

        run.send(0, event("EHAM", "late", "20:45:00", temperature_c=99, wx_string="FG"))
        run.send(
            1,
            event("LFPG", "accepted", "20:45:00", temperature_c=1),
            event("LFPG", "close", "21:10:00"),
        )
        run.read(count=12)

    records = run.read()
    log = run.log
    assert log.read_text().count("Skipping invalid METAR") == 2
    assert "event_id='late' late_count=1" in log.read_text()
    versions = defaultdict(list)
    warnings = []
    for row in records:
        if isinstance(row, MetarStats):
            versions[row.airport_id, row.window_start.hour].append(row)
        else:
            warnings.append((row.airport_id, row.event_id, row.rule, row.value, row.wx_code))
    assert sorted(warnings) == [
        ("EHAM", "demo-m1", "low_visibility", 800, None),
        ("EHAM", "demo-m1", "wind_gust", 35, None),
        ("EHAM", "late", "fog", None, "FG"),
    ]
    assert {
        key: [(s.observation_count, s.avg_temperature_c, s.is_final) for s in rows]
        for key, rows in versions.items()
    } == {
        ("EHAM", 20): [(1, 2, False), (2, 3, False), (2, 3, True)],
        ("EDDF", 21): [(1, 5, False), (2, 5, False)],
        ("LFPG", 20): [(1, 5, False), (2, 3, False), (2, 3, True)],
        ("LFPG", 21): [(1, 5, False)],
    }
    for rows in versions.values():
        assert all(a.processed_at < b.processed_at for a, b in pairwise(rows))
    final = versions["EHAM", 20][-1]
    assert (final.max_wind_speed_kt, final.max_wind_gust_kt, final.min_visibility_m) == (
        20,
        35,
        800,
    )
    assert final.avg_dewpoint_c is final.avg_altimeter_hpa is None


def recovery_run(path, mode):
    run = KafkaRun(path)
    corrected = SECOND | dict(event_id="correction", event_time=FIRST["event_time"])
    opened = event("EHAM", "opened", "21:10:00", wx_string="FG")
    late = event("EHAM", "late", "20:45:00", wx_string="FG")
    update = event("EHAM", "update", "21:05:00", wx_string="+TSRA", temperature_c=1)
    late2 = event("EHAM", "late2", "20:50:00", wind_speed_kt=25)
    end = event("EHAM", "end", "22:10:00")
    crash = mode if mode in ("before", "after") else None

    def finish():
        run.send(0, late2, late2, FIRST, opened, late, update, end, update)
        run.wait_offset(15)

    with run.running(crash):
        run.send(0, FIRST, FIRST, corrected, opened, late, late)
        run.read(count=8)
        run.wait_offset(6)
        if crash or mode == "control":
            run.send(0, update)
        if mode == "control":
            run.wait_offset(7)
            finish()

    if mode != "control":
        assert run.offset() == (7 if mode == "after" else 6)
        if mode == "cold":
            run.state = path / "empty-state"
            assert not run.state.exists()
        else:
            assert any(run.state.rglob("CURRENT"))
        with run.running():
            if not crash:
                run.send(0, update)
            finish()

    assert run.offset() == 15
    assert run.counters() == {"late_count": 2, "duplicate_count": 8}
    records = run.read()
    if mode == "before":
        # The broker received two alerts and one snapshot in the aborted transaction.
        assert len(run.read(isolation="read_uncommitted")) == len(records) + 3

    rows = [s for s in records if isinstance(s, MetarStats)]
    alerts = [a for a in records if isinstance(a, MetarAlert)]
    assert [
        (s.window_start.hour, s.observation_count, s.avg_temperature_c, s.is_final) for s in rows
    ] == [
        (20, 1, 2, False),
        (20, 2, 3, False),
        (21, 1, 5, False),
        (20, 2, 3, True),
        (21, 2, 3, False),
        (22, 1, 5, False),
        (21, 2, 3, True),
    ]
    for hour in (20, 21):
        versions = [s.processed_at for s in rows if s.window_start.hour == hour]
        assert all(a < b for a, b in pairwise(versions))
    assert [(a.event_id, a.rule) for a in alerts] == [
        ("demo-m1", "low_visibility"),
        ("demo-m1", "wind_gust"),
        ("opened", "fog"),
        ("late", "fog"),
        ("update", "thunderstorm"),
        ("update", "heavy_precipitation"),
        ("late2", "strong_wind"),
    ]
    # Preserve order and multiplicity within each output topic, ignoring only the clock.
    return [row.model_dump(exclude={"processed_at"}) for row in rows + alerts]


@pytest.fixture(scope="module")
def control(tmp_path_factory):
    return recovery_run(tmp_path_factory.mktemp("control"), "control")


@pytest.mark.parametrize("mode", ["warm", "cold", "before", "after"])
def test_processor_recovery(tmp_path, control, mode):
    assert recovery_run(tmp_path, mode) == control
