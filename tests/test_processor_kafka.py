"""Run the real entry point with private topics, groups and state on a test broker."""

import json
import os
import shlex
import signal
import subprocess
import sys
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from itertools import pairwise
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest
from confluent_kafka import (
    Consumer,
    ConsumerGroupState,
    ConsumerGroupTopicPartitions,
    IsolationLevel,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec
from quixstreams.state.metadata import CHANGELOG_TTL_STAMPED_HEADER
from quixstreams.state.rocksdb.ttl_codec import decode_ttl_value

from src.schemas import MetarAlert, MetarStats

BROKER = os.getenv("TEST_METAR_KAFKA")
COMPOSE_PROJECT = os.getenv("TEST_METAR_COMPOSE_PROJECT")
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

    def send(self, partition, *events, key=None, on_delivery=None):
        for row in events:
            self.producer.produce(
                self.raw,
                partition=partition,
                key=key or row["airport_id"].encode(),
                value=json.dumps(row).encode(),
                on_delivery=on_delivery,
            )
        assert self.producer.flush(10) == 0

    def offsets(self, partitions):
        request = ConsumerGroupTopicPartitions(
            self.group, [TopicPartition(self.raw, partition) for partition in partitions]
        )
        result = self.admin.list_consumer_group_offsets(
            [request], require_stable=True, request_timeout=10
        )
        positions = result[self.group].result().topic_partitions
        for partition in positions:
            error = partition.error
            if error is not None and error.code() != KafkaError.UNSTABLE_OFFSET_COMMIT:
                raise KafkaException(error)
        # The coordinator can briefly withhold an offset while a transaction
        # is settling. Treat it as unavailable until a stable fetch succeeds.
        return {
            partition.partition: partition.offset for partition in positions if not partition.error
        }

    def offset(self):
        return self.offsets([0]).get(0)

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
                assert monotonic() < deadline, (
                    records,
                    self.log.read_text() if self.log.exists() else "See Compose processor logs",
                )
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


# These keys cover partitions 0..5 with librdkafka's keyed default partitioner.
AIRPORTS = ("LFPG", "EDDF", "EHAM", "KDEN", "EGLL", "KSFO")


def wait_assignment(run, replicas):
    deadline = monotonic() + 90
    while monotonic() < deadline:
        future = run.admin.describe_consumer_groups([run.group], request_timeout=10)[run.group]
        try:
            group = future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.GROUP_ID_NOT_FOUND:
                raise
        else:
            if group.state == ConsumerGroupState.STABLE and len(group.members) == replicas:
                assignment = {
                    member.host: sorted(
                        tp.partition
                        for tp in member.assignment.topic_partitions
                        if tp.topic == run.raw
                    )
                    for member in group.members
                }
                assert len(assignment) == replicas
                assert all(assignment.values()), assignment
                assert sorted(p for partitions in assignment.values() for p in partitions) == list(
                    range(6)
                ), assignment
                print(f"{run.group}, {replicas} replica(s): {assignment}", flush=True)
                return {p: owner for owner, partitions in assignment.items() for p in partitions}
        sleep(0.5)
    pytest.fail(f"{run.group} did not stabilize with {replicas} replica(s)")


def send_scale_batch(run, batch, expected_offset):
    def check_delivery(error, message):
        assert not error, error
        assert message.partition() == AIRPORTS.index(message.key().decode())

    # RD_KAFKA_PARTITION_UA delegates partition selection to the producer.
    run.send(-1, *batch, on_delivery=check_delivery)
    expected = dict.fromkeys(range(6), expected_offset)
    deadline = monotonic() + 90
    while (offsets := run.offsets(range(6))) != expected:
        assert monotonic() < deadline, (expected, offsets)
        sleep(0.25)


def output_counts(records):
    return Counter(row.model_dump_json(exclude={"processed_at"}) for row in records)


@pytest.mark.skipif(not COMPOSE_PROJECT, reason="set TEST_METAR_COMPOSE_PROJECT for scaling")
def test_processor_compose_scaling(tmp_path):
    assert COMPOSE_PROJECT.startswith("awm-scale-"), "Use a private awm-scale-* project"
    compose = [
        *shlex.split(os.getenv("TEST_METAR_COMPOSE", "docker compose")),
        "-p",
        COMPOSE_PROJECT,
    ]
    # The test owns the processor service in this isolated project.
    assert not subprocess.check_output(
        [*compose, "ps", "-q", "processor"], stdin=subprocess.DEVNULL, timeout=30
    ).strip()
    run = KafkaRun(tmp_path)
    env = dict(os.environ, PROCESSOR_GROUP=run.group, PROCESSOR_TOPIC_PREFIX=run.prefix)

    def compose_processor(*args):
        subprocess.run([*compose, *args, "processor"], env=env, check=True, timeout=240)

    seed = [event(a, f"{a}-seed", "20:10:00", temperature_c=2, wx_string="FG") for a in AIRPORTS]
    second = [
        event(a, f"{a}-second", "20:30:00", temperature_c=6, wind_speed_kt=25) for a in AIRPORTS
    ]
    third = [event(a, f"{a}-third", "20:45:00", temperature_c=10) for a in AIRPORTS]
    boundary = [event(a, f"{a}-close", "21:10:00") for a in AIRPORTS]
    batches = [(seed, 1), (seed, 2), (second, 3), (second, 4), (third + boundary, 6)]

    try:
        compose_processor("up", "-d", "--build", "--no-deps", "--scale", "processor=1")
        first_owners = wait_assignment(run, 1)
        send_scale_batch(run, *batches[0])
        first_output = run.read()
        assert len(first_output) == 12

        compose_processor("up", "-d", "--no-deps", "--no-recreate", "--scale", "processor=3")
        three_owners = wait_assignment(run, 3)
        moved_up = [p for p in range(6) if three_owners[p] != first_owners[p]]
        assert moved_up
        send_scale_batch(run, *batches[1])
        assert output_counts(run.read()) == output_counts(first_output)
        send_scale_batch(run, *batches[2])
        second_output = run.read()
        assert len(second_output) == 24
        for partition in moved_up:
            airport = AIRPORTS[partition]
            assert any(
                row.airport_id == airport
                and isinstance(row, MetarStats)
                and (row.observation_count, row.avg_temperature_c, row.is_final) == (2, 4, False)
                for row in second_output
            )
            print(f"{airport} [{partition}] scale-up: 1 → 2 observations, mean 2 → 4 °C")

        compose_processor("up", "-d", "--no-deps", "--no-recreate", "--scale", "processor=1")
        final_owners = wait_assignment(run, 1)
        moved_down = [p for p in range(6) if final_owners[p] != three_owners[p]]
        assert moved_down
        send_scale_batch(run, *batches[3])
        assert output_counts(run.read()) == output_counts(second_output)
        send_scale_batch(run, *batches[4])
    finally:
        compose_processor("stop")

    scaled = run.read()
    stats = [row for row in scaled if isinstance(row, MetarStats)]
    alerts = [row for row in scaled if isinstance(row, MetarAlert)]
    finals = [row for row in stats if row.is_final]
    assert sorted(
        (row.airport_id, row.observation_count, row.avg_temperature_c) for row in finals
    ) == sorted((airport, 3, 6) for airport in AIRPORTS)
    assert (len(stats), len(alerts)) == (30, 12)
    print(f"Scale-down moved {[AIRPORTS[p] for p in moved_down]}: final count 3, mean 6 °C")

    reference = KafkaRun(tmp_path / "control")
    reference.log.parent.mkdir()
    with reference.running():
        for batch, offset in batches:
            send_scale_batch(reference, batch, offset)
    assert output_counts(scaled) == output_counts(reference.read())
    print("read_committed: 30 snapshots (6 final), 12 alerts; content and counts match control")
