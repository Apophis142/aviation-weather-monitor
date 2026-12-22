"""Replay local normalized JSONL observations to Kafka at a controlled rate."""

import argparse
import math
import os
import sys
import time
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka import KafkaException, Producer
from dotenv import load_dotenv

from .normalize import kafka_message
from .schemas import Metar, Pirep

Event = Metar | Pirep
INPUT_TYPES = {
    "metar": ("metar.raw", Metar),
    "metar.raw": ("metar.raw", Metar),
    "pirep": ("pirep.raw", Pirep),
    "pirep.raw": ("pirep.raw", Pirep),
}


class ReplayInputError(ValueError):
    """The replay input cannot be read or validated."""


@dataclass(frozen=True)
class InputEvent:
    line: int
    event: Event


@dataclass(frozen=True)
class DeliveryFailure:
    event_index: int
    line: int
    event_id: str
    topic: str
    key: str
    error: str


@dataclass(frozen=True)
class ReplayResult:
    input_type: str
    topic: str
    path: Path
    target_rate: float
    total: int
    delivered: int
    failed: int
    started_at: datetime
    finished_at: datetime
    elapsed_seconds: float
    sending_seconds: float
    achieved_rate: float | None
    partitions: dict[int, int]
    failures: tuple[DeliveryFailure, ...]

    @property
    def ok(self) -> bool:
        return self.failed == 0 and self.delivered == self.total


def resolve_input_type(input_type: str) -> tuple[str, type[Metar] | type[Pirep]]:
    try:
        return INPUT_TYPES[input_type.strip().lower()]
    except KeyError:
        raise ReplayInputError(
            f"Unsupported input type {input_type!r}; expected metar.raw or pirep.raw"
        ) from None


def load_input(path: Path, input_type: str) -> tuple[str, list[InputEvent]]:
    """Validate every JSONL row before any event is published."""
    topic, model = resolve_input_type(input_type)
    path = Path(path)
    if not path.is_file():
        raise ReplayInputError(f"{path}: input file does not exist")

    items: list[InputEvent] = []
    try:
        with path.open(encoding="utf-8") as stream:
            for line_no, line in enumerate(stream, 1):
                if not line.strip():
                    continue
                try:
                    event = model.model_validate_json(line, strict=True)
                except ValueError as exc:
                    raise ReplayInputError(
                        f"{path}:{line_no}: invalid {topic} event: {exc}"
                    ) from exc
                message_topic, key, _ = kafka_message(event)
                if message_topic != topic or not key:
                    raise ReplayInputError(f"{path}:{line_no}: event does not match {topic}")
                items.append(InputEvent(line_no, event))
    except (OSError, UnicodeError) as exc:
        raise ReplayInputError(f"{path}: {exc}") from exc

    if not items:
        raise ReplayInputError(f"{path}: no replay events")
    return topic, items


def load_events(path: Path, input_type: str) -> list[Event]:
    _, items = load_input(path, input_type)
    return [item.event for item in items]


def make_producer(broker: str, timeout_seconds: float) -> Producer:
    return Producer(
        {
            "bootstrap.servers": broker,
            "enable.idempotence": True,
            "message.timeout.ms": max(1, int(timeout_seconds * 1000)),
            # Standard keyed routing. Non-empty keys map deterministically to partitions.
            "partitioner": "consistent_random",
        }
    )


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Replay clock must return an aware UTC datetime")
    return value.astimezone(UTC)


def _produce(producer: Producer, topic: str, key: bytes, value: bytes, callback) -> None:
    try:
        producer.produce(topic, key=key, value=value, on_delivery=callback)
    except BufferError:
        producer.poll(0.5)
        producer.produce(topic, key=key, value=value, on_delivery=callback)


def replay_file(
    path: Path,
    input_type: str,
    *,
    target_rate: float,
    broker: str | None = None,
    topic_prefix: str = "",
    timeout_seconds: float = 30.0,
    producer: Producer | None = None,
    monotonic: Callable[[], float] | None = None,
    sleep: Callable[[float], None] | None = None,
    utcnow: Callable[[], datetime] | None = None,
) -> ReplayResult:
    """Publish validated events in source order at ``target_rate`` events per second.

    Kafka receives the topic, key and JSON value produced by ``kafka_message``.
    ``event_id`` and ``event_time`` are preserved; ``ingested_at`` is replaced with
    the UTC time immediately before each submission.
    """
    if not math.isfinite(target_rate) or target_rate <= 0:
        raise ValueError("target_rate must be a positive finite number")
    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be a positive finite number")

    topic, items = load_input(Path(path), input_type)
    client = producer
    if client is None:
        if not broker:
            raise ReplayInputError("Kafka broker is required when no producer is provided")
        client = make_producer(broker, timeout_seconds)

    clock = monotonic or time.monotonic
    sleeper = sleep or time.sleep
    now = utcnow or (lambda: datetime.now(UTC))

    started_at = _utc(now())
    schedule_start = clock()
    first_submission: float | None = None
    last_submission: float | None = None
    delivered = 0
    pending: dict[int, DeliveryFailure] = {}
    failures: list[DeliveryFailure] = []
    partition_counts: Counter[int] = Counter()

    for index, item in enumerate(items, 1):
        deadline = schedule_start + (index - 1) / target_rate
        while (delay := deadline - clock()) > 0:
            sleeper(delay)

        submitted_at = _utc(now())
        stamped = item.event.model_copy(update={"ingested_at": submitted_at})
        message_topic, key, payload = kafka_message(stamped)
        event_topic = topic_prefix + message_topic
        key_bytes = key.encode("utf-8")
        value_bytes = payload.encode("utf-8")

        submitted_mono = clock()
        if first_submission is None:
            first_submission = submitted_mono
        last_submission = submitted_mono

        entry = DeliveryFailure(
            event_index=index,
            line=item.line,
            event_id=stamped.event_id,
            topic=event_topic,
            key=key,
            error="",
        )
        pending[index] = entry

        def on_delivery(error, message, entry=entry) -> None:
            nonlocal delivered
            if pending.pop(entry.event_index, None) is None:
                return
            if error is not None:
                failures.append(replace(entry, error=str(error) or type(error).__name__))
                return
            delivered += 1
            if message is not None:
                partition_counts[message.partition()] += 1

        try:
            _produce(client, event_topic, key_bytes, value_bytes, on_delivery)
        except (BufferError, KafkaException) as exc:
            pending.pop(index, None)
            failures.append(replace(entry, error=str(exc) or type(exc).__name__))
        else:
            client.poll(0)

    flush_error: str | None = None
    try:
        client.flush(timeout_seconds)
    except KafkaException as exc:
        flush_error = str(exc) or type(exc).__name__

    if pending:
        reason = f"delivery timeout after {timeout_seconds:g}s"
        if flush_error:
            reason += f" (flush failed: {flush_error})"
        for index in sorted(pending):
            failures.append(replace(pending[index], error=reason))
        pending.clear()

    finished_at = _utc(now())
    finished_mono = clock()
    elapsed_seconds = max(finished_mono - schedule_start, 0.0)
    sending_seconds = 0.0
    if first_submission is not None and last_submission is not None:
        sending_seconds = max(last_submission - first_submission, 0.0)
    achieved_rate = None
    if len(items) > 1 and sending_seconds > 0:
        achieved_rate = (len(items) - 1) / sending_seconds

    failures.sort(key=lambda failure: failure.event_index)
    return ReplayResult(
        input_type=topic,
        topic=topic_prefix + topic,
        path=Path(path),
        target_rate=target_rate,
        total=len(items),
        delivered=delivered,
        failed=len(failures),
        started_at=started_at,
        finished_at=finished_at,
        elapsed_seconds=elapsed_seconds,
        sending_seconds=sending_seconds,
        achieved_rate=achieved_rate,
        partitions=dict(sorted(partition_counts.items())),
        failures=tuple(failures),
    )


def format_replay_result(result: ReplayResult) -> str:
    rate = "n/a" if result.achieved_rate is None else f"{result.achieved_rate:.2f}/s"
    partitions = ",".join(f"{partition}={count}" for partition, count in result.partitions.items())
    return (
        f"Replay {result.topic}: events={result.total} delivered={result.delivered} "
        f"failed={result.failed} target_rate={result.target_rate:.2f}/s "
        f"achieved_rate={rate} elapsed={result.elapsed_seconds:.3f}s "
        f"partitions={partitions or 'none'}"
    )


def print_failures(result: ReplayResult, stream=None) -> None:
    if stream is None:
        stream = sys.stderr
    for failure in result.failures:
        print(
            f"delivery failed: event={failure.event_index} line={failure.line} "
            f"id={failure.event_id!r} topic={failure.topic} key={failure.key!r}: "
            f"{failure.error}",
            file=stream,
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--type",
        "--input-type",
        dest="input_type",
        required=True,
        help="Input type: metar.raw (or metar) or pirep.raw (or pirep)",
    )
    parser.add_argument(
        "--input",
        "--file",
        dest="input_path",
        required=True,
        type=Path,
        help="Local JSONL file",
    )
    parser.add_argument(
        "--rate",
        "--events-per-second",
        dest="rate",
        required=True,
        type=float,
        help="Target publication rate in events per second",
    )
    parser.add_argument(
        "--broker",
        "--bootstrap-servers",
        dest="broker",
        help="Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS)",
    )
    parser.add_argument(
        "--topic-prefix",
        default="",
        help="Optional topic prefix for isolated test topics",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        help="Delivery timeout in seconds (default: KAFKA_MESSAGE_TIMEOUT_MS or 30)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    load_dotenv()

    if not math.isfinite(args.rate) or args.rate <= 0:
        parser.error("--rate must be a positive finite number")
    broker = args.broker or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    if not broker:
        parser.error("--broker or KAFKA_BOOTSTRAP_SERVERS is required")
    timeout_seconds = args.timeout
    if timeout_seconds is None:
        try:
            timeout_seconds = float(os.getenv("KAFKA_MESSAGE_TIMEOUT_MS", "30000")) / 1000
        except ValueError:
            parser.error("KAFKA_MESSAGE_TIMEOUT_MS must be numeric")
    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        parser.error("--timeout must be a positive finite number")

    try:
        result = replay_file(
            args.input_path,
            args.input_type,
            target_rate=args.rate,
            broker=broker,
            topic_prefix=args.topic_prefix,
            timeout_seconds=timeout_seconds,
        )
    except ReplayInputError as exc:
        print(f"replay input error: {exc}", file=sys.stderr)
        return 2
    except KafkaException as exc:
        print(f"Kafka error: {exc}", file=sys.stderr)
        return 1

    print_failures(result)
    print(format_replay_result(result))
    return 0 if result.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
