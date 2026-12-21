"""One Quix Streams pipeline for validated METAR observations."""

import json
import logging
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from math import isfinite
from pathlib import Path

from pydantic import AwareDatetime, TypeAdapter
from quixstreams import Application, State, message_context
from quixstreams.dataframe import StreamingDataFrame
from quixstreams.models import Topic, TopicConfig

from src.processor.core import HourlyState, detect_alerts, window_key
from src.schemas import Metar, MetarAlert, MetarStats

LOG = logging.getLogger(__name__)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)
GRACE = timedelta(minutes=10)
TOPIC_CONFIG = TopicConfig(num_partitions=6, replication_factor=1)
_UTC_TIME = TypeAdapter(AwareDatetime)


def decode_observation(payload: bytes | None, key: bytes | None) -> Metar:
    if payload is None:
        raise ValueError("Missing METAR value")
    data = json.loads(payload.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Expected a JSON object")
    for name in ("event_time", "ingested_at"):
        value = data.get(name)
        if not isinstance(value, str) or not value.endswith("Z"):
            raise ValueError(f"Expected UTC {name} ending in Z")
        data[name] = _UTC_TIME.validate_python(value)
    event = Metar.model_validate(data, strict=True)
    if key != event.airport_id.encode():
        raise ValueError("Kafka key does not match airport_id")
    # Quix window bounds are unsigned, and the end must fit in MetarStats.
    if not EPOCH <= event.event_time <= datetime.max.replace(tzinfo=UTC) - HOUR:
        raise ValueError("Unrepresentable event_time window")
    if len(event.cloud_layers) > 4 or any(
        layer.base_ft_agl is not None and not isfinite(layer.base_ft_agl)
        for layer in event.cloud_layers
    ):
        raise ValueError("Invalid cloud layers")
    return event


def _validated(payload, key, timestamp, headers):
    try:
        return decode_observation(payload, key)
    except (ValueError, RecursionError) as exc:
        ctx = message_context()
        LOG.warning(
            "Skipping invalid METAR %s[%d] offset=%d: %s",
            ctx.topic,
            ctx.partition,
            ctx.offset,
            str(exc).splitlines()[0],
        )
        return None


def event_timestamp_ms(event: Metar, key, timestamp, headers) -> int:
    return (event.event_time - EPOCH) // timedelta(milliseconds=1)


# Quix stores JSON. Pydantic only restores constructor arguments by default,
# so restore the accumulator's init=False fields with their declared types too.
_HOURLY = TypeAdapter(HourlyState)
_ACCUMULATORS = {
    field.name: TypeAdapter(field.type) for field in fields(HourlyState) if not field.init
}


def _restore(data: dict) -> HourlyState:
    state = _HOURLY.validate_python(data)
    for name, adapter in _ACCUMULATORS.items():
        setattr(state, name, adapter.validate_python(data[name]))
    return state


def _next_version(previous: str) -> datetime:
    # The sink orders snapshots by processed_at, even if the clock moves back.
    return max(datetime.now(UTC), datetime.fromisoformat(previous) + timedelta(microseconds=1))


def accumulate(previous: dict | None, event: Metar) -> dict:
    if previous is None:
        state = HourlyState(window_key(event))
        now = datetime.now(UTC)
    else:
        state = _restore(previous["state"])
        now = _next_version(previous["processed_at"])
    state.add(event)
    return {"state": _HOURLY.dump_python(state, mode="json"), "processed_at": now.isoformat()}


def snapshot(aggregate: dict, *, final: bool) -> MetarStats:
    version = aggregate["processed_at"]
    return _restore(aggregate["state"]).to_stats(
        processed_at=_next_version(version) if final else datetime.fromisoformat(version),
        is_final=final,
    )


def build_application(
    broker: str,
    state_dir: Path,
    *,
    group: str,
    topic_prefix: str = "",
) -> Application:
    app = Application(
        broker_address=broker,
        consumer_group=group,
        auto_offset_reset="earliest",
        # If Kafka discarded unread input, resetting would silently destroy state.
        auto_recover_from_source_offset_out_of_range=False,
        consumer_extra_config={"isolation.level": "read_committed"},
        state_dir=state_dir,
        use_changelog_topics=True,
        processing_guarantee="exactly-once",
        commit_interval=1.0,
    )
    raw = app.topic(topic_prefix + "metar.raw", value_deserializer="bytes", config=TOPIC_CONFIG)
    stats = app.topic(topic_prefix + "metar.stats", config=TOPIC_CONFIG)
    alerts = app.topic(topic_prefix + "metar.alerts", config=TOPIC_CONFIG)
    configure_pipeline(app.dataframe(raw), stats, alerts)
    return app


def configure_pipeline(raw: StreamingDataFrame, stats: Topic, alerts: Topic) -> None:
    events = (
        raw.apply(_validated, metadata=True)
        .filter(lambda event: event is not None)
        .set_timestamp(event_timestamp_ms)
    )
    context = events.processing_context
    events.register_store()

    def partition_state(partition: int) -> State:
        # Use the current checkpoint, including writes from earlier rows in this batch.
        return context.checkpoint.get_store_transaction(events.stream_id, partition).as_state()

    def first_delivery(event: Metar) -> bool:
        ctx = message_context()
        state = partition_state(ctx.partition)
        marker = f"seen:{event.event_id}"
        if not state.exists(marker):
            # No TTL: an arbitrarily late duplicate must not produce another alert.
            state.set(marker, 1)
            return True

        total = state.get("duplicate_count", 0) + 1
        state.set("duplicate_count", total)
        LOG.info(
            "Duplicate METAR %s[%d] offset=%d event_id=%r duplicate_count=%d",
            ctx.topic,
            ctx.partition,
            ctx.offset,
            event.event_id,
            total,
        )
        return False

    def publish(topic: Topic, result: MetarStats | MetarAlert):
        # Use the same transactional producer as the dataframe and changelogs.
        context.producer.produce(
            topic=topic.name,
            key=result.airport_id.encode(),
            value=result.model_dump_json().encode(),
        )

    def check_alerts(event: Metar):
        for alert in detect_alerts(event, processed_at=datetime.now(UTC)):
            publish(alerts, alert)

    def publish_current(aggregate, event, key, timestamp, headers):
        publish(stats, snapshot(aggregate, final=False))
        return False  # Keep the window open. Only event time triggers expiration.

    def count_late(event, key, timestamp, late_by, start, end, store, topic, partition, offset):
        state = partition_state(partition)
        total = state.get("late_count", 0) + 1
        state.set("late_count", total)
        LOG.warning(
            "Late METAR %s[%d] offset=%d event_id=%r late_count=%d",
            topic,
            partition,
            offset,
            event.event_id,
            total,
        )
        return False  # Already logged here.

    # One reduction per accepted record. Both current() and final() would run it twice.
    unique = events.filter(first_delivery)
    unique.update(check_alerts)
    closed = (
        unique.tumbling_window(
            duration_ms=HOUR,
            grace_ms=GRACE,
            name="hourly",
            after_update=publish_current,
            on_late=count_late,
        )
        .reduce(reducer=accumulate, initializer=lambda event: accumulate(None, event))
        .final(closing_strategy="partition")
    )
    closed.update(lambda window: publish(stats, snapshot(window["value"], final=True)))
