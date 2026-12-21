"""Run two fresh METAR groups on an explicitly selected test Kafka."""

import argparse
import hashlib
import json
import os
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import uuid4

from confluent_kafka import (
    Consumer,
    ConsumerGroupState,
    ConsumerGroupTopicPartitions,
    IsolationLevel,
    KafkaError,
    KafkaException,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec
from quixstreams.state.metadata import CHANGELOG_TTL_STAMPED_HEADER
from quixstreams.state.rocksdb.ttl_codec import decode_ttl_value

from scripts.replay_metrics import compare, finalize, measure
from src.processor.core import window_key
from src.replay import load_events, replay_file
from src.schemas import Metar, MetarAlert, MetarStats

PARTS = range(6)


def wait_until(deadline):
    if monotonic() >= deadline:
        raise TimeoutError("Kafka wait timed out")


@contextmanager
def processors(broker, prefix, replicas, directory):
    children = []
    with TemporaryDirectory() as root:
        try:
            for i in range(replicas):
                env = dict(
                    os.environ,
                    KAFKA_BOOTSTRAP_SERVERS=broker,
                    PROCESSOR_GROUP=prefix + "group",
                    PROCESSOR_TOPIC_PREFIX=prefix,
                    PROCESSOR_STATE_DIR=f"{root}/{i}",
                )
                with (directory / f"processor-{i}.log").open("w") as log:
                    children.append(
                        subprocess.Popen(
                            [sys.executable, "-m", "src.processor"],
                            env=env,
                            stdout=log,
                            stderr=subprocess.STDOUT,
                        )
                    )
            yield children
        finally:
            for child in children:
                child.terminate()
            for child in children:
                try:
                    child.wait(30)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
            if sys.exc_info()[0] is None and any(c.returncode for c in children):
                raise RuntimeError("processor failed or shutdown timed out, check logs")


class Probe:
    def __init__(self, broker, prefix):
        self.broker = broker
        self.admin = AdminClient({"bootstrap.servers": broker})
        self.group = prefix + "group"
        self.raw, self.stats, self.alerts = [
            prefix + "metar." + t for t in ("raw", "stats", "alerts")
        ]
        self.change = f"changelog__{self.group}--{self.raw}--default"
        topics = [NewTopic(t, 6, 1) for t in (self.raw, self.stats, self.alerts)]
        for future in self.admin.create_topics(topics, request_timeout=15).values():
            future.result()

    def ready(self, children):
        deadline = monotonic() + 90
        while True:
            wait_until(deadline)
            if any(c.poll() is not None for c in children):
                raise RuntimeError("processor exited, check logs")
            try:
                group = self.admin.describe_consumer_groups([self.group], request_timeout=10)[
                    self.group
                ].result()
            except KafkaException as exc:
                if exc.args[0].code() not in (
                    KafkaError.GROUP_ID_NOT_FOUND,
                    KafkaError._TIMED_OUT,
                    KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
                ):
                    raise
            else:
                owners = {
                    m.member_id: sorted(
                        tp.partition for tp in m.assignment.topic_partitions if tp.topic == self.raw
                    )
                    for m in group.members
                }
                if (
                    group.state == ConsumerGroupState.STABLE
                    and len(owners) == len(children)
                    and all(owners.values())
                    and sorted(sum(owners.values(), [])) == list(PARTS)
                ):
                    return owners
            sleep(0.25)

    def ends(self, topics):
        futures = self.admin.list_offsets(
            {TopicPartition(t, p): OffsetSpec.latest() for t in topics for p in PARTS},
            isolation_level=IsolationLevel.READ_UNCOMMITTED,
            request_timeout=10,
        )
        return {(tp.topic, tp.partition): f.result().offset for tp, f in futures.items()}

    def sample(self):
        parts = [TopicPartition(self.raw, p) for p in PARTS]
        req = ConsumerGroupTopicPartitions(self.group, parts)
        offsets = (
            self.admin.list_consumer_group_offsets([req], require_stable=True, request_timeout=10)[
                self.group
            ]
            .result()
            .topic_partitions
        )
        committed = {}
        for tp in offsets:
            if tp.error:
                if tp.error.code() == KafkaError.UNSTABLE_OFFSET_COMMIT:
                    return None
                raise KafkaException(tp.error)
            committed[tp.partition] = max(tp.offset, 0)
        ends = {p: n for (_, p), n in self.ends([self.raw]).items()}
        lag = {p: ends[p] - committed[p] for p in PARTS}
        return {"end": ends, "committed": committed, "lag": lag, "total": sum(lag.values())}

    def read(self, topics, starts=None):
        ends = self.ends(topics)
        pending = {key for key, end in ends.items() if end > (starts or {}).get(key, 0)}
        records = defaultdict(list)
        config = {
            "bootstrap.servers": self.broker,
            "group.id": self.group + "-audit",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
        }
        with closing(Consumer(config)) as reader:
            reader.assign([TopicPartition(t, p, (starts or {}).get((t, p), 0)) for t, p in pending])
            deadline = monotonic() + 45
            while pending:
                wait_until(deadline)
                msg = reader.poll(0.25)
                if msg is None:
                    continue
                key = msg.topic(), msg.partition()
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        raise KafkaException(msg.error())
                    if msg.offset() >= ends[key]:
                        pending.discard(key)
                else:
                    records[msg.topic()].append(msg)
        return records, ends


def decode(messages, model):
    for msg in messages:
        row = model.model_validate_json(msg.value(), strict=True)
        if row.airport_id.encode() != msg.key():
            raise ValueError("wrong airport key")
        yield row


def counts(messages):
    result = {p: {"duplicate_count": 0, "late_count": 0} for p in PARTS}
    for msg in messages:
        if msg.key() in (b'"duplicate_count"', b'"late_count"'):
            value = msg.value()
            if dict(msg.headers() or []).get(CHANGELOG_TTL_STAMPED_HEADER):
                _, value = decode_ttl_value(value)
            result[msg.partition()][json.loads(msg.key())] = json.loads(value)
    return result


def publish(probe, path, rate, prefix, report, base=None):
    samples = report["lag_samples"] = []
    start = monotonic()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            replay_file, path, "metar", broker=probe.broker, target_rate=rate, topic_prefix=prefix
        )
        deadline = None
        while True:
            sample = probe.sample()
            elapsed = monotonic() - start
            if sample:
                samples.append({"seconds": elapsed, **sample})
            if future.done():
                if deadline is None:
                    result = future.result()
                    report.update(
                        started_at=result.started_at.isoformat(),
                        delivered=result.delivered,
                        failed=result.failed,
                        partitions=result.partitions,
                        delivery_s=result.elapsed_seconds,
                        attempts_per_s=result.achieved_rate,
                        delivered_per_s=result.delivered / result.elapsed_seconds,
                    )
                    if not result.ok or set(result.partitions) != set(PARTS):
                        raise ValueError(
                            f"delivery failed or incomplete coverage: {result.failures[:3]}"
                        )
                    expected = {p: (base or {}).get(p, 0) + result.partitions[p] for p in PARTS}
                    deadline = monotonic() + 60
                wait_until(deadline)
                if sample and sample["end"] == sample["committed"] == expected:
                    report["drain_s"] = elapsed
                    return
            sleep(0.1)


def closing_events(raw):
    when = max(window_key(e)[1] for events in raw.values() for e in events) + timedelta(minutes=70)
    return [
        raw[p][-1].model_copy(
            update={
                "event_id": f"closing-{p}",
                "event_time": when,
                "raw_text": "SYNTHETIC CLOSING EVENT",
            }
        )
        for p in PARTS
    ]


def run(args, path, directory, report):
    prefix = report["prefix"]
    probe = Probe(args.broker, prefix)
    with processors(args.broker, prefix, report["replicas"], directory) as children:
        report["assignment"] = probe.ready(children)
        publish(probe, path, args.rate, prefix, report)
        topics = [probe.raw, probe.stats, probe.alerts]
        rows, ends = probe.read([*topics, probe.change])
        raw = defaultdict(list)
        for msg in rows[probe.raw]:
            raw[msg.partition()].extend(decode([msg], Metar))
        order = {p: [e.event_id for e in raw[p]] for p in PARTS}
        report["order_sha256"] = hashlib.sha256(json.dumps(order).encode()).hexdigest()
        if {p: len(raw[p]) for p in PARTS} != report["partitions"]:
            raise ValueError("raw delivery mismatch")
        stats = list(decode(rows[probe.stats], MetarStats))
        metrics, windows, accepted = measure(
            raw,
            stats,
            list(decode(rows[probe.alerts], MetarAlert)),
            counts(rows[probe.change]),
            report["drain_s"],
        )
        report.update(metrics)
        closers = closing_events(raw)
        closing_path = directory / "closing.jsonl"
        closing_path.write_text("".join(e.model_dump_json() + "\n" for e in closers))
        closing_report = report["closing"] = {}
        publish(probe, closing_path, args.rate, prefix, closing_report, report["partitions"])
        tail, _ = probe.read(topics, ends)
        if closing_report["partitions"] != {p: 1 for p in PARTS}:
            raise ValueError("closing coverage mismatch")
        extra = list(decode(tail[probe.stats], MetarStats))
        own = [r for r in extra if not r.is_final]
        if sorted((r.airport_id, r.window_start) for r in own) != sorted(
            map(window_key, closers)
        ) or any(r.observation_count != 1 for r in own):
            raise ValueError("unexpected closing snapshots")
        own_alerts = list(decode(tail[probe.alerts], MetarAlert))
        if any(a.event_id not in {e.event_id for e in closers} for a in own_alerts):
            raise ValueError("unexpected alerts after drain")
        closing_report.update(
            own_stats=len(own), own_alerts=len(own_alerts), triggered_finals=len(extra) - len(own)
        )
        report.update(finalize([r for r in stats + extra if r.is_final], windows, accepted))
        if probe.ready(children) != report["assignment"]:
            raise ValueError("assignment changed")


def save(path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", required=True)
    parser.add_argument("--input", type=Path, default=Path("data/replay/metar.duplicates.jsonl"))
    parser.add_argument("--rate", type=float, default=20)
    parser.add_argument("--out", type=Path, default=Path("data/local/replay") / uuid4().hex)
    args = parser.parse_args()
    args.out.mkdir(parents=True)
    print(args.out, flush=True)
    summary = {"ok": False}
    reports = []
    try:
        path = args.out / "input.jsonl"
        data = args.input.read_bytes()
        path.write_bytes(data)
        load_events(path, "metar")
        for n in (1, 3):
            directory = args.out / str(n)
            directory.mkdir()
            report = {
                "ok": False,
                "input": str(args.input),
                "sha256": hashlib.sha256(data).hexdigest(),
                "target_rate": args.rate,
                "partition_count": 6,
                "replicas": n,
                "prefix": f"bench-{uuid4().hex[:16]}-",
            }
            try:
                run(args, path, directory, report)
                report["ok"] = True
                reports.append(report)
            except Exception as exc:
                report["error"] = repr(exc)
                raise
            finally:
                save(directory / "result.json", report)
        compare(*reports)
        summary.update(ok=True, finals=len(report["finals"]), alerts=len(report["alerts"]))
        print(summary)
    except Exception as exc:
        summary["error"] = repr(exc)
        raise
    finally:
        save(args.out / "comparison.json", summary)


if __name__ == "__main__":
    main()
