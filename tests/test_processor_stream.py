import json
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from quixstreams import MessageContext
from quixstreams.dataframe import DataFrameRegistry, StreamingDataFrame
from quixstreams.models import Topic, TopicConfig, TopicManager
from quixstreams.models.topics.exceptions import TopicNotFoundError
from quixstreams.state.rocksdb.partition import RocksDBStorePartition
from quixstreams.state.rocksdb.windowed.partition import WindowedRocksDBStorePartition

from src.processor.__main__ import main
from src.processor.stream import accumulate, configure_pipeline, decode_observation, snapshot
from src.schemas import MetarAlert, MetarStats

SAMPLE = Path(__file__).resolve().parents[1] / "data/samples/metar.raw.jsonl"
FIRST, SECOND, QUIET = map(json.loads, SAMPLE.read_text().splitlines())


def encode(data):
    return json.dumps(data).encode()


@pytest.mark.parametrize(
    "change",
    [
        {"event_time": "2026-12-12T21:00:00+01:00"},
        {"ingested_at": "2026-12-12T20:31:00"},
        {"event_time": 0},
        {"event_time": "2026-12-12X21:10:00Z"},
        {"event_time": "1969-12-31T23:59:59Z"},
        {"event_time": "9999-12-31T23:00:00Z"},
        {"event_id": ""},
        {"wind_speed_kt": -1},
        {"temperature_c": "4"},
        {"cloud_layers": [{}] * 5},
        {"cloud_layers": [{"base_ft_agl": float("inf")}]},
        {"unknown": True},
    ],
)
def test_rejects_invalid_wire_fields(change):
    with pytest.raises(ValueError):
        decode_observation(encode(FIRST | change), b"EHAM")


@pytest.mark.parametrize("payload", [None, b"[]", b"null", b"{", b"\xff"])
def test_rejects_invalid_payload(payload):
    with pytest.raises(ValueError):
        decode_observation(payload, b"EHAM")


@pytest.mark.parametrize("key", [None, b"", b"EDDF", b"\xff"])
def test_rejects_invalid_key(key):
    with pytest.raises(ValueError):
        decode_observation(encode(FIRST), key)


def test_json_state_preserves_accumulators_and_orders_versions_when_clock_moves_back():
    first = decode_observation(encode(FIRST | dict(dewpoint_c=2, altimeter_hpa=1010)), b"EHAM")
    second = decode_observation(encode(SECOND | dict(altimeter_hpa=1012)), b"EHAM")
    saved = json.loads(encode(accumulate(None, first)))
    future = datetime.now(UTC) + timedelta(days=1)
    saved["processed_at"] = future.isoformat()
    updated = accumulate(saved, second)
    current = snapshot(updated, final=False)
    final = snapshot(json.loads(encode(updated)), final=True)
    assert future < current.processed_at < final.processed_at
    assert final == current.model_copy(
        update={"processed_at": final.processed_at, "is_final": True}
    )
    assert (final.observation_count, final.avg_temperature_c, final.avg_dewpoint_c) == (2, 3, 2)
    assert (final.max_wind_speed_kt, final.max_wind_gust_kt, final.avg_altimeter_hpa) == (
        20,
        35,
        1011,
    )
    assert final.min_visibility_m == 800


@pytest.fixture
def pipeline(tmp_path):
    # Use the real Quix graph and RocksDB transactions without connecting to Kafka.
    raw = Topic("metar.raw", value_deserializer="bytes")
    raw.broker_config = TopicConfig(6, 1, {"retention.ms": "604800000"})
    registry = DataFrameRegistry()
    context = Mock()
    frame = StreamingDataFrame(
        raw,
        topic_manager=TopicManager(Mock(), "test"),
        registry=registry,
        processing_context=context,
    )
    registry.register_root(frame)
    configure_pipeline(frame, Topic("metar.stats"), Topic("metar.alerts"))
    results = []

    def capture(topic, key, value):
        model = {"metar.stats": MetarStats, "metar.alerts": MetarAlert}[topic]
        result = model.model_validate_json(value)
        assert key == result.airport_id.encode()
        results.append(result)

    context.producer.produce.side_effect = capture

    def process(offset, airport, time, **changes):
        event = (
            QUIET
            | dict(event_id=str(offset), airport_id=airport, event_time=f"2026-12-12T{time}Z")
            | changes
        )
        frame.test(
            encode(event),
            key=airport.encode(),
            timestamp=0,
            ctx=MessageContext(raw.name, partition=0, offset=offset, size=1),
        )

    with (
        closing(WindowedRocksDBStorePartition(str(tmp_path / "windows"))) as windows,
        closing(RocksDBStorePartition(str(tmp_path / "counts"))) as counts,
    ):
        window_tx, count_tx = windows.begin(), counts.begin()
        context.checkpoint.get_store_transaction.side_effect = (
            lambda stream_id, partition, store_name=None: window_tx if store_name else count_tx
        )
        yield process, results, count_tx.as_state()


def test_quix_pipeline_closes_all_due_windows_once(pipeline):
    process, results, state = pipeline
    process(0, "EHAM", "20:58:00")
    process(1, "EDDF", "20:59:59.999999")
    process(2, "EHAM", "21:00:00")
    process(3, "LFPG", "21:09:59.999999")
    process(4, "EHAM", "20:10:00")
    assert [r.observation_count for r in results] == [1, 1, 1, 1, 2]
    assert all(not r.is_final for r in results)
    process(5, "LFPG", "23:10:00")
    finals = [r for r in results if r.is_final]
    assert sorted((r.airport_id, r.window_start.hour, r.observation_count) for r in finals) == [
        ("EDDF", 20, 1),
        ("EHAM", 20, 2),
        ("EHAM", 21, 1),
        ("LFPG", 21, 1),
    ]
    results.clear()
    process(6, "EHAM", "20:45:00", wx_string="+TSRA TS")
    process(7, "KJFK", "22:59:59")
    assert state.get("late_count") == 2
    assert sorted(r.rule for r in results) == ["heavy_precipitation", "thunderstorm"]


def test_duplicates_do_not_advance_windows_or_repeat_alerts(pipeline):
    process, results, state = pipeline
    process(0, "EHAM", "20:00:00", event_id="initial", wind_speed_kt=25)
    process(1, "EHAM", "20:00:00", event_id="initial", wind_speed_kt=25)
    # A reused ID must not move the partition clock even with a changed payload.
    process(2, "EHAM", "23:00:00", event_id="initial", wx_string="FG")
    process(3, "EHAM", "20:00:00", event_id="correction", wind_speed_kt=30)
    assert state.get("duplicate_count") == 2
    assert not state.exists("late_count")
    alerts = [r for r in results if isinstance(r, MetarAlert)]
    assert [(a.event_id, a.value) for a in alerts] == [("initial", 25), ("correction", 30)]
    snapshots = [r for r in results if isinstance(r, MetarStats)]
    assert [(s.observation_count, s.max_wind_speed_kt, s.is_final) for s in snapshots] == [
        (1, 25, False),
        (2, 30, False),
    ]


def test_old_ids_survive_time_jump_and_unique_late_arrivals(pipeline):
    process, results, state = pipeline
    process(0, "EHAM", "20:00:00", event_id="old", wx_string="FG")
    process(1, "EDDF", "", event_time="2027-12-12T23:00:00Z")
    results.clear()
    for offset, event_id in enumerate(["old", "late_count", "late_count", "old"], start=2):
        process(offset, "EHAM", "20:00:00", event_id=event_id, wx_string="FG")
    assert [(r.event_id, r.rule) for r in results] == [("late_count", "fog")]
    assert state.get("late_count") == 1
    assert state.get("duplicate_count") == 3


def test_invalid_record_does_not_reserve_id(pipeline):
    process, results, state = pipeline
    process(0, "EHAM", "20:00:00", event_id="retry", visibility_m=-1)
    process(1, "EHAM", "20:00:00", event_id="retry", visibility_m=800)
    assert not state.exists("duplicate_count")
    alert, stats = results
    assert alert.rule == "low_visibility"
    assert stats.observation_count == 1


def test_startup_retries_missing_metadata_only_before_processing(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    app = Mock()
    app.run.side_effect = TopicNotFoundError("runtime")
    with (
        patch(
            "src.processor.__main__.build_application", side_effect=[TopicNotFoundError(), app]
        ) as build,
        patch("src.processor.__main__.time.sleep"),
        pytest.raises(TopicNotFoundError, match="runtime"),
    ):
        main()
    assert build.call_count == 2
    app.run.assert_called_once_with(collect=False)
