import hashlib
import io
import json
import math
import re
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path

import pytest
from confluent_kafka import KafkaError, KafkaException

from scripts.prepare_replay_data import DEFAULT_SOURCE, prepare_data
from src import replay
from src.normalize import kafka_message
from src.replay import (
    ReplayInputError,
    format_replay_result,
    load_events,
    print_failures,
    replay_file,
)
from src.schemas import Metar, Pirep

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_METAR = ROOT / "data/samples/metar.raw.jsonl"
SAMPLE_PIREP = ROOT / "data/samples/pirep.raw.jsonl"
DATA = ROOT / "data/replay"


class FakeMessage:
    def __init__(self, partition):
        self._partition = partition

    def partition(self):
        return self._partition


class FakeProducer:
    def __init__(
        self,
        *,
        fail_callbacks=(),
        fail_produce=(),
        leave_pending=(),
        partitions=None,
    ):
        self.messages = []
        self.attempts = 0
        self.fail_callbacks = set(fail_callbacks)
        self.fail_produce = set(fail_produce)
        self.leave_pending = set(leave_pending)
        self.partitions = partitions or {}
        self.callbacks = []

    def produce(self, topic, key, value, on_delivery):
        self.attempts += 1
        attempt = self.attempts
        if attempt in self.fail_produce:
            raise KafkaException(KafkaError(KafkaError._MSG_TIMED_OUT))
        self.messages.append((topic, key, value))
        self.callbacks.append((attempt, on_delivery, key))

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        remaining = 0
        callbacks, self.callbacks = self.callbacks, []
        for attempt, on_delivery, key in callbacks:
            if attempt in self.leave_pending:
                remaining += 1
                continue
            if attempt in self.fail_callbacks:
                on_delivery(RuntimeError("broker rejected message"), None)
            else:
                partition = self.partitions.get(key.decode(), 0)
                on_delivery(None, FakeMessage(partition))
        return remaining


def write_jsonl(path, records):
    path.write_text(
        "".join(json.dumps(record, separators=(",", ":")) + "\n" for record in records),
        encoding="utf-8",
    )


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_replay_metar_preserves_order_and_stamps_ingested_at():
    source_events = [
        Metar.model_validate_json(line) for line in SAMPLE_METAR.read_text().splitlines()
    ]
    stamp_values = iter(
        datetime(2026, 12, 21, 18, 0, index, 500000, tzinfo=UTC) for index in range(5)
    )
    now = [10.0]

    def monotonic():
        return now[0]

    def sleep(delay):
        now[0] += delay

    producer = FakeProducer(partitions={"EHAM": 2})
    result = replay_file(
        SAMPLE_METAR,
        "metar.raw",
        target_rate=10,
        broker="unused:9092",
        producer=producer,
        monotonic=monotonic,
        sleep=sleep,
        utcnow=lambda: next(stamp_values),
    )

    assert result.ok and result.total == result.delivered == 3 and result.failed == 0
    assert result.input_type == result.topic == "metar.raw"
    assert result.partitions == {2: 3}
    assert result.sending_seconds == pytest.approx(0.2)
    assert result.achieved_rate == pytest.approx(10.0)

    delivered = [Metar.model_validate_json(value) for _, _, value in producer.messages]
    assert [event.event_id for event in delivered] == [event.event_id for event in source_events]
    assert [event.event_time for event in delivered] == [
        event.event_time for event in source_events
    ]
    assert [event.ingested_at for event in delivered] == [
        datetime(2026, 12, 21, 18, 0, index, 500000, tzinfo=UTC) for index in range(1, 4)
    ]
    assert all(
        event.ingested_at != source.ingested_at
        for event, source in zip(delivered, source_events, strict=True)
    )
    assert [key for _, key, _ in producer.messages] == [b"EHAM"] * 3
    for (topic, _, value), event in zip(producer.messages, delivered, strict=True):
        assert topic == "metar.raw"
        assert kafka_message(event)[2] == value.decode()


def test_replay_pirep_uses_event_id_key_and_optional_topic_prefix():
    source_events = [
        Pirep.model_validate_json(line) for line in SAMPLE_PIREP.read_text().splitlines()
    ]
    producer = FakeProducer()
    result = replay_file(
        SAMPLE_PIREP,
        "pirep",
        target_rate=100,
        broker="unused:9092",
        topic_prefix="test-run-",
        producer=producer,
    )

    assert result.ok and result.input_type == "pirep.raw" and result.topic == "test-run-pirep.raw"
    assert [topic for topic, _, _ in producer.messages] == ["test-run-pirep.raw"] * 2
    assert [key for _, key, _ in producer.messages] == [
        event.event_id.encode() for event in source_events
    ]
    assert [Pirep.model_validate_json(value).event_id for _, _, value in producer.messages] == [
        event.event_id for event in source_events
    ]


def test_replay_rejects_invalid_input_before_sending(tmp_path):
    lines = SAMPLE_METAR.read_text().splitlines()
    bad = tmp_path / "bad.jsonl"
    bad.write_text(f"{lines[0]}\n{{bad json\n{lines[1]}\n", encoding="utf-8")
    producer = FakeProducer()
    with pytest.raises(ReplayInputError, match=r"bad\.jsonl:2:"):
        replay_file(bad, "metar.raw", target_rate=10, broker="unused:9092", producer=producer)
    assert producer.messages == []

    with pytest.raises(ReplayInputError, match="invalid pirep.raw event"):
        load_events(SAMPLE_METAR, "pirep.raw")
    with pytest.raises(ReplayInputError, match="Unsupported input type"):
        load_events(SAMPLE_METAR, "taf")
    with pytest.raises(ReplayInputError, match="does not exist"):
        load_events(tmp_path / "missing.jsonl", "metar.raw")
    empty = tmp_path / "empty.jsonl"
    empty.write_text("\n", encoding="utf-8")
    with pytest.raises(ReplayInputError, match="no replay events"):
        load_events(empty, "metar.raw")

    for rate in (0, -1, math.nan, math.inf):
        with pytest.raises(ValueError, match="target_rate"):
            replay_file(
                SAMPLE_METAR,
                "metar.raw",
                target_rate=rate,
                broker="unused:9092",
                producer=FakeProducer(),
            )


def test_replay_reports_callback_produce_and_flush_failures(tmp_path):
    sample = json.loads(SAMPLE_METAR.read_text().splitlines()[0])
    records = [
        sample | {"event_id": f"event-{index}", "airport_id": airport}
        for index, airport in enumerate(("EHAM", "EDDF", "LFPG", "KDEN"), 1)
    ]
    path = tmp_path / "events.jsonl"
    write_jsonl(path, records)
    producer = FakeProducer(
        fail_callbacks={2},
        fail_produce={3},
        leave_pending={4},
    )

    result = replay_file(
        path,
        "metar.raw",
        target_rate=1000,
        broker="unused:9092",
        producer=producer,
        utcnow=lambda: datetime(2026, 12, 21, 18, 0, tzinfo=UTC),
    )

    assert not result.ok
    assert (result.total, result.delivered, result.failed) == (4, 1, 3)
    assert result.partitions == {0: 1}
    assert [
        (failure.event_index, failure.line, failure.event_id) for failure in result.failures
    ] == [
        (2, 2, "event-2"),
        (3, 3, "event-3"),
        (4, 4, "event-4"),
    ]
    assert "broker rejected message" in result.failures[0].error
    assert "_MSG_TIMED_OUT" in result.failures[1].error
    assert "delivery timeout" in result.failures[2].error

    summary = format_replay_result(result)
    assert "events=4 delivered=1 failed=3" in summary
    stream = io.StringIO()
    print_failures(result, stream)
    assert stream.getvalue().count("delivery failed:") == 3
    assert "event-2" in stream.getvalue() and "event-4" in stream.getvalue()


def test_replay_requested_rate_controls_real_submission():
    producer = FakeProducer()
    result = replay_file(
        DATA / "metar.late.jsonl",
        "metar.raw",
        target_rate=25,
        broker="unused:9092",
        producer=producer,
    )
    assert result.ok and result.total == 18
    assert 0.55 <= result.sending_seconds <= 1.2
    assert 18 <= result.achieved_rate <= 28
    summary = format_replay_result(result)
    assert "target_rate=25.00/s" in summary
    assert "achieved_rate=" in summary


def test_cli_reports_success_failure_and_input_errors(monkeypatch, capsys):
    monkeypatch.setattr(
        replay,
        "make_producer",
        lambda broker, timeout: FakeProducer(partitions={"EHAM": 2}),
    )
    code = replay.main(
        [
            "--type",
            "metar",
            "--input",
            str(SAMPLE_METAR),
            "--rate",
            "1000",
            "--broker",
            "unused:9092",
            "--timeout",
            "5",
        ]
    )
    captured = capsys.readouterr()
    assert code == 0
    assert "events=3 delivered=3 failed=0" in captured.out
    assert "target_rate=1000.00/s" in captured.out
    assert "partitions=2=3" in captured.out
    assert captured.err == ""

    monkeypatch.setattr(
        replay,
        "make_producer",
        lambda broker, timeout: FakeProducer(fail_callbacks={1}),
    )
    code = replay.main(
        [
            "--type",
            "metar.raw",
            "--input",
            str(SAMPLE_METAR),
            "--rate",
            "1000",
            "--broker",
            "unused:9092",
            "--timeout",
            "5",
        ]
    )
    captured = capsys.readouterr()
    assert code == 1
    assert "delivery failed: event=1" in captured.err
    assert "failed=1" in captured.out

    code = replay.main(
        [
            "--type",
            "metar.raw",
            "--input",
            "data/replay/missing.jsonl",
            "--rate",
            "10",
            "--broker",
            "unused:9092",
        ]
    )
    captured = capsys.readouterr()
    assert code == 2
    assert "input file does not exist" in captured.err


def test_prepared_replay_datasets_and_manifest():
    manifest = json.loads((DATA / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["source"]["record_count"] == 67
    assert manifest["source"]["stations"] == ["LFPG", "EDDF", "EHAM", "KDEN", "EGLL", "KSFO"]
    assert (
        sha256(DATA / manifest["source"]["raw_json_file"]) == manifest["source"]["raw_json_sha256"]
    )
    assert (
        sha256(DATA / manifest["source"]["normalizer_csv_file"])
        == manifest["source"]["normalizer_csv_sha256"]
    )
    for name, info in manifest["files"].items():
        assert sha256(DATA / name) == info["sha256"]

    baseline = load_events(DATA / "metar.baseline.jsonl", "metar.raw")
    assert len(baseline) == 67
    assert len({event.event_id for event in baseline}) == 67
    assert {event.airport_id for event in baseline} == set(manifest["source"]["stations"])
    assert baseline == sorted(
        baseline, key=lambda event: (event.event_time, event.airport_id, event.event_id)
    )
    assert {event.ingested_at for event in baseline} == {datetime(2026, 12, 21, 17, 0, tzinfo=UTC)}
    assert all(kafka_message(event)[0] == "metar.raw" for event in baseline)

    duplicate_events = load_events(DATA / "metar.duplicates.jsonl", "metar.raw")
    duplicates = manifest["files"]["metar.duplicates.jsonl"]
    assert len(duplicate_events) == 79
    assert Counter(event.event_id for event in duplicate_events).most_common(1)[0][1] == 2
    assert duplicates["duplicate_deliveries"] == 12
    assert len(duplicates["duplicates"]) == 12
    for item in duplicates["duplicates"]:
        assert duplicate_events[item["position"] - 1].event_id == item["event_id"]
        assert baseline[item["original_position"] - 1].event_id == item["event_id"]

    late_events = load_events(DATA / "metar.late.jsonl", "metar.raw")
    late_info = manifest["files"]["metar.late.jsonl"]
    assert len(late_events) == 18
    assert len({event.event_id for event in late_events}) == 18
    assert {event.event_id for event in late_events} <= {event.event_id for event in baseline}
    for airport, ordered_ids in late_info["per_airport_order"].items():
        actual_ids = [event.event_id for event in late_events if event.airport_id == airport]
        assert actual_ids == ordered_ids
        opening, closing, late = [event for event in late_events if event.airport_id == airport]
        window_start = opening.event_time.replace(minute=0, second=0, microsecond=0)
        assert closing.event_time >= window_start + timedelta(hours=1, minutes=10)
        assert window_start <= late.event_time < window_start + timedelta(hours=1)
        assert late.event_time < closing.event_time
    for item in late_info["late_arrivals"]:
        event = late_events[item["position"] - 1]
        assert event.event_id == item["event_id"]
        assert event.airport_id == item["airport_id"]

    synthetic = load_events(DATA / "metar.synthetic-10x.jsonl", "metar.raw")
    synthetic_info = manifest["files"]["metar.synthetic-10x.jsonl"]
    assert synthetic_info["synthetic"] is True
    assert len(synthetic) == 670
    assert len({event.event_id for event in synthetic}) == 670
    assert all(event.event_id.startswith("synthetic-") for event in synthetic)
    assert not ({event.event_id for event in synthetic} & {event.event_id for event in baseline})
    assert {event.airport_id for event in synthetic} == set(manifest["source"]["stations"])
    assert synthetic == sorted(synthetic, key=lambda event: event.event_time)
    by_airport = defaultdict(list)
    for event in synthetic:
        by_airport[event.airport_id].append(event)
        match = re.match(r"^(?:METAR|SPECI)\s+[A-Z0-9]{4}\s+(\d{2})\d{4}Z\b", event.raw_text)
        assert match and int(match.group(1)) == event.event_time.day
    assert all(
        all(a.event_time < b.event_time for a, b in pairwise(events))
        for events in by_airport.values()
    )


def test_prepare_script_reproduces_committed_datasets(tmp_path):
    prepare_data(DEFAULT_SOURCE, tmp_path, synthetic_multiplier=10)
    expected = {path.relative_to(DATA) for path in DATA.rglob("*") if path.is_file()}
    actual = {path.relative_to(tmp_path) for path in tmp_path.rglob("*") if path.is_file()}
    assert actual == expected
    for relative in sorted(expected):
        assert (tmp_path / relative).read_bytes() == (DATA / relative).read_bytes(), relative
