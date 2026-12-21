"""Verify the 6.1 controls on a dedicated Kafka and PostgreSQL stand."""

import argparse
import json
import os
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic, sleep

from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    IsolationLevel,
    KafkaError,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, OffsetSpec
from psycopg.errors import UndefinedTable

from src import db_sink

ROOT = Path(os.getenv("E2E61_DIR", "data/local/e2e-6.1"))
TOPICS = db_sink.TOPICS
TABLES = {topic: topic.replace(".", "_") for topic in TOPICS}
SINK_GROUP = "db-sink-pirep-raw-v1"
OUTPUTS = ("metar.stats", "metar.alerts")
BARRIER_ID = "e2e61-barrier"


@dataclass
class Record:
    partition: int
    offset: int
    payload: dict


def read(admin, config, isolation):
    settings = {} if isolation == "default" else {"isolation.level": isolation}
    assigned = [TopicPartition(topic, p, 0) for topic in TOPICS for p in range(6)]
    # The physical end includes transaction markers. A read_committed EOF can
    # appear before that end while a transaction is still pending.
    futures = admin.list_offsets(
        {p: OffsetSpec.latest() for p in assigned},
        isolation_level=IsolationLevel.READ_UNCOMMITTED,
        request_timeout=5,
    )
    ends = {(p.topic, p.partition): result.result(5).offset for p, result in futures.items()}
    items = {topic: [] for topic in TOPICS}
    with closing(
        Consumer(
            config
            | settings
            | {
                "group.id": "e2e61-audit",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
            }
        )
    ) as consumer:
        consumer.assign(assigned)
        deadline = monotonic() + 30
        while ends and monotonic() < deadline:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            key = msg.topic(), msg.partition()
            if error := msg.error():
                assert error.code() == KafkaError._PARTITION_EOF, error
                if key in ends and msg.offset() >= ends[key]:
                    ends.pop(key)
                continue
            model, key_field = TOPICS[msg.topic()]
            payload = model.model_validate_json(msg.value()).model_dump(mode="json")
            assert msg.key().decode() == payload[key_field]
            items[msg.topic()].append(Record(msg.partition(), msg.offset(), payload))
            print(
                isolation,
                *key,
                msg.offset(),
                msg.key().decode(),
                json.dumps(payload, sort_keys=True),
            )
        assert not ends, f"{isolation} did not reach Kafka end: {ends}"
    return items


def load_rows(db):
    return {
        topic: [row[0] for row in db.execute(f"SELECT payload FROM {table}")]
        for topic, table in TABLES.items()
    }


def wait_rows(db, raw_ids, alert_ids, start, closer, timeout):
    expected_pireps = {"demo-p1", "demo-p2", "e2e61-pirep-raw"}
    expected_alerts = {(eid, rule) for eid in alert_ids for rule in ("low_visibility", "wind_gust")}
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        try:
            rows = load_rows(db)
        except UndefinedTable:
            pending = "DB sink has not created the tables"
        else:
            missing = {
                "metar.raw": raw_ids - {r["event_id"] for r in rows["metar.raw"]},
                "pirep.raw": expected_pireps - {r["event_id"] for r in rows["pirep.raw"]},
                "metar.alerts": expected_alerts
                - {(r["event_id"], r["rule"]) for r in rows["metar.alerts"]},
            }
            windows = {
                r["window_start"]: r for r in rows["metar.stats"] if r["airport_id"] == "EHAM"
            }
            target = windows.get(start, {})
            ready = target.get("observation_count") == 2 and target.get("is_final") == bool(closer)
            next_window = not closer or closer in windows
            if not any(missing.values()) and ready and next_window:
                return
            pending = (
                f"missing IDs/rules={missing}, control window={target}, next window={next_window}"
            )
        sleep(0.25)
    raise AssertionError(f"Timed out waiting for expected PostgreSQL rows: {pending}")


def is_aborted(topic, row):
    return (
        row["airport_id"] == "ZZZZ"
        if topic == "metar.stats"
        else row["event_id"] == "e2e61-metar-abort"
    )


def is_barrier(topic, row):
    return (
        row["airport_id"] == BARRIER_ID if topic == "metar.stats" else row["event_id"] == BARRIER_ID
    )


def publish_barriers(config, aborted):
    producer = Producer(config | {"transactional.id": "e2e61-audit-barrier"})
    producer.init_transactions(15)
    producer.begin_transaction()
    for topic, records in aborted.items():
        # A dedicated DB key keeps the marker from overwriting a leaked row.
        model, _ = TOPICS[topic]
        payload = records[0].payload | {"airport_id": BARRIER_ID, "processed_at": datetime.now(UTC)}
        if topic == "metar.alerts":
            payload["event_id"] = BARRIER_ID
        producer.produce(
            topic,
            key=BARRIER_ID,
            value=model.model_validate(payload).model_dump_json(),
            partition=records[0].partition,
        )
    producer.commit_transaction(15)


def wait_barriers(admin, db, barriers, timeout):
    # Sink commits Kafka offsets only after PostgreSQL commits the matching row.
    targets = {TopicPartition(topic, r.partition): r.offset + 1 for topic, r in barriers.items()}
    request = ConsumerGroupTopicPartitions(SINK_GROUP, list(targets))
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        remaining = min(5, deadline - monotonic())
        positions = (
            admin.list_consumer_group_offsets(
                [request], require_stable=True, request_timeout=remaining
            )[SINK_GROUP]
            .result()
            .topic_partitions
        )
        offsets = {TopicPartition(p.topic, p.partition): p.offset for p in positions if not p.error}
        if all(offsets.get(tp, -1) >= target for tp, target in targets.items()):
            rows = load_rows(db)
            for topic, marker in barriers.items():
                assert marker.payload in rows[topic], (topic, marker)
                tp = TopicPartition(topic, marker.partition)
                print(
                    f"BARRIER PASS {topic} {marker.partition}:{marker.offset}, sink offset={offsets[tp]}"
                )
            return rows
        sleep(0.25)
    raise AssertionError(
        f"Timed out waiting for DB sink offsets: actual={offsets}, required={targets}"
    )


def check_abort(admin, config, db, timeout):
    uncommitted = read(admin, config, "read_uncommitted")
    aborted = {
        topic: [r for r in uncommitted[topic] if is_aborted(topic, r.payload)] for topic in OUTPUTS
    }
    assert [len(aborted[topic]) for topic in OUTPUTS] == [1, 2], aborted
    assert all(len({r.partition for r in batch}) == 1 for batch in aborted.values()), aborted

    committed = read(admin, config, "read_committed")
    # Reuse previously committed barriers when repeating the audit of this stand.
    existing = {
        topic for topic in OUTPUTS if any(is_barrier(topic, r.payload) for r in committed[topic])
    }
    assert not existing or existing == set(OUTPUTS), existing
    if not existing:
        publish_barriers(config, aborted)
        committed = read(admin, config, "read_committed")

    barriers = {}
    for topic in OUTPUTS:
        (marker,) = (r for r in committed[topic] if is_barrier(topic, r.payload))
        assert all(
            r.partition == marker.partition and r.offset < marker.offset for r in aborted[topic]
        )
        barriers[topic] = marker
    actual = wait_barriers(admin, db, barriers, timeout)

    default = read(admin, config, "default")
    for topic in TOPICS:
        assert keyed(default[topic]) == keyed(committed[topic]), topic
    for topic in OUTPUTS:
        assert not any(is_aborted(topic, r.payload) for r in committed[topic]), topic
        assert not any(is_aborted(topic, r) for r in actual[topic]), topic
        print(
            f"ISOLATION PASS {topic}: {len(aborted[topic])} only read_uncommitted; 0 in PostgreSQL"
        )
    return committed, actual


def keyed(records):
    return {(r.partition, r.offset): r.payload for r in records}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("open", "closed", "abort"))
    parser.add_argument("--timeout", type=int, default=90, help="seconds per DB wait")
    args = parser.parse_args()
    if args.timeout < 1:
        parser.error("--timeout must be positive")

    mode = args.mode
    start = (
        json.loads((ROOT / "metar-open.jsonl").read_text().splitlines()[0])["event_time"][:13]
        + ":00:00Z"
    )
    next_start = None
    raw_ids = {"e2e61-metar-1": 1, "e2e61-metar-2-alert": 2}
    alert_ids = {"e2e61-metar-2-alert"}
    expected = [(1, 4, 12, None, 3, None, 1012, False), (2, 3, 20, 800, 2.5, 35, 1011, False)]
    if mode != "open":
        raw_ids["e2e61-metar-3-close"] = 1
        alert_ids.add("e2e61-metar-3-close")
        expected.append((*expected[-1][:-1], True))
        next_start = (datetime.fromisoformat(start) + timedelta(hours=1)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
    if mode == "abort":
        raw_ids["e2e61-metar-abort"] = 1

    config = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]}
    admin = AdminClient(config)
    with db_sink.connect() as db:
        db.execute("SET statement_timeout TO '3s'")
        wait_rows(db, set(raw_ids), alert_ids, start, next_start, args.timeout)
        if mode == "abort":
            committed, actual = check_abort(admin, config, db, args.timeout)
        else:
            committed = read(admin, config, "read_committed")
            actual = load_rows(db)

    for topic, rows in actual.items():
        for row in rows:
            print("postgres", TABLES[topic], json.dumps(row, sort_keys=True))
    kafka = {topic: [r.payload for r in records] for topic, records in committed.items()}
    assert Counter(r["event_id"] for r in kafka["metar.raw"]) == raw_ids
    assert Counter(r["event_id"] for r in actual["metar.raw"]) == dict.fromkeys(raw_ids, 1)
    assert all(r in kafka["metar.raw"] for r in actual["metar.raw"])
    assert Counter(r["event_id"] for r in actual["pirep.raw"]) == {
        "demo-p1": 1,
        "demo-p2": 1,
        "e2e61-pirep-raw": 1,
    }
    assert len(kafka["pirep.raw"]) == 3 and all(
        r in kafka["pirep.raw"] for r in actual["pirep.raw"]
    )
    for source in map(json.loads, Path("data/samples/pirep.raw.jsonl").read_text().splitlines()):
        row = next(r for r in actual["pirep.raw"] if r["event_id"] == source["event_id"])
        assert all(row[k] == v for k, v in source.items() if k != "ingested_at")

    fields = (
        "observation_count",
        "avg_temperature_c",
        "max_wind_speed_kt",
        "min_visibility_m",
        "avg_dewpoint_c",
        "max_wind_gust_kt",
        "avg_altimeter_hpa",
        "is_final",
    )
    stats = [r for r in kafka["metar.stats"] if not is_barrier("metar.stats", r)]
    window = [r for r in stats if r["window_start"] == start and r["airport_id"] == "EHAM"]
    assert [tuple(r[field] for field in fields) for r in window] == expected
    latest = {(r["airport_id"], r["window_start"]): r for r in kafka["metar.stats"]}
    assert len(stats) == len(expected) + bool(next_start)
    assert len(latest) == len(actual["metar.stats"])
    assert all(latest[(r["airport_id"], r["window_start"])] == r for r in actual["metar.stats"])

    alerts = [r for r in kafka["metar.alerts"] if not is_barrier("metar.alerts", r)]
    assert Counter(
        (r["event_id"], r["rule"], r["value"], r["threshold"], r["unit"]) for r in alerts
    ) == {
        (eid, rule, value, threshold, unit): 1
        for eid in alert_ids
        for rule, value, threshold, unit in (
            ("low_visibility", 800, 1000, "m"),
            ("wind_gust", 35, 35, "kt"),
        )
    }
    assert len(kafka["metar.alerts"]) == len(actual["metar.alerts"])
    assert all(r in kafka["metar.alerts"] for r in actual["metar.alerts"])
    print(f"verified {mode}")


if __name__ == "__main__":
    main()
