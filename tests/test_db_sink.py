import os
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest

from src import airports, db_sink
from src.schemas import Pirep

NOW = datetime(2026, 12, 20, 12, tzinfo=UTC)


def message():
    report = Pirep(
        event_id="test-report",
        event_time=NOW,
        ingested_at=NOW,
        airport_id=None,
        lat=51,
        lon=4,
        remarks=None,
        raw_text="UA /TB MOD",
        turbulence=[{"intensity": "MOD"}],
    )
    msg = Mock()
    msg.topic.return_value = "pirep.raw"
    msg.key.return_value = b"test-report"
    msg.value.return_value = report.model_dump_json().encode()
    msg.error.return_value = None
    return msg


def test_persist_commits_only_after_transaction():
    db, consumer, msg = Mock(), Mock(), message()
    consumer.commit.return_value = []
    calls = []
    transaction = Mock()
    transaction.__enter__ = Mock()
    transaction.__exit__ = Mock(side_effect=lambda *_: calls.append("committed"))
    db.transaction.return_value = transaction
    consumer.commit.side_effect = lambda **kwargs: calls.append("offset") or []
    db_sink.persist(db, consumer, msg)
    assert calls == ["committed", "offset"]
    consumer.commit.assert_called_once_with(message=msg, asynchronous=False)


def test_persist_failure_does_not_ack():
    db, consumer, msg = Mock(), Mock(), message()
    db.transaction.return_value = nullcontext()
    db.execute.side_effect = RuntimeError
    with pytest.raises(RuntimeError):
        db_sink.persist(db, consumer, msg)
    msg.key.return_value = b"other"
    with pytest.raises(ValueError):
        db_sink.persist(db, consumer, msg)
    consumer.commit.assert_not_called()


@pytest.mark.skipif(os.getenv("TEST_PIREP_POSTGRES") != "1", reason="requires local PostgreSQL")
def test_postgres_roundtrip():
    consumer, msg = Mock(), message()
    consumer.commit.return_value = []
    with db_sink.connect() as db:
        db.execute("SET search_path TO pg_temp")
        db_sink.initialize(db)
        db_sink.persist(db, consumer, msg)
        db_sink.persist(db, consumer, msg)
        rows = db_sink.read_reports(db, NOW, NOW + timedelta(hours=1))
        assert len(rows) == 1
        assert rows[0]["turbulence"][0]["intensity"] == "MOD"
        assert not db_sink.read_reports(db, NOW - timedelta(hours=1), NOW)


def metar_message(topic, **fields):
    import json

    msg = Mock()
    msg.topic.return_value = topic
    msg.key.return_value = b"EHAM"
    msg.error.return_value = None
    msg.value.return_value = json.dumps({"airport_id": "EHAM", **fields}, default=str).encode()
    return msg


def window(**changes):
    fields = dict(
        window_start=NOW,
        window_end=NOW + timedelta(hours=1),
        observation_count=2,
        avg_temperature_c=3,
        max_wind_speed_kt=20,
        min_visibility_m=800,
        min_visibility_is_lower_bound=False,
        is_final=False,
        processed_at=NOW + timedelta(minutes=30),
    )
    return metar_message("metar.stats", **(fields | changes))


def test_metar_validation_before_commit():
    db, consumer = Mock(), Mock()
    for msg in (
        window(window_end=NOW),
        window(processed_at=NOW.replace(tzinfo=None)),
        window(observation_count=0),
        metar_message(
            "metar.alerts",
            event_id="a",
            event_time=NOW,
            processed_at=NOW,
            rule="fog",
            value=5,
            threshold=3,
            unit="m",
        ),
    ):
        with pytest.raises(ValueError):
            db_sink.persist(db, consumer, msg)
    db.execute.assert_not_called()
    consumer.commit.assert_not_called()


@pytest.mark.skipif(os.getenv("TEST_PIREP_POSTGRES") != "1", reason="requires local PostgreSQL")
def test_metar_postgres():
    from pathlib import Path

    from src.schemas import Metar

    consumer = Mock()
    consumer.commit.return_value = []
    end = NOW + timedelta(hours=1)
    sample = Path("data/samples/metar.raw.jsonl").read_text().splitlines()[0]
    fields = Metar.model_validate_json(sample).model_dump()
    fields.update(event_time=NOW, ingested_at=NOW, event_id="a")
    with db_sink.connect() as db:
        db.execute("SET search_path TO pg_temp")
        db_sink.initialize(db)
        db_sink.initialize(db)
        for changes in (
            {},
            {},
            {"event_id": "b", "ingested_at": NOW + timedelta(minutes=1)},
            {"event_id": "c", "event_time": end},
        ):
            db_sink.persist(db, consumer, metar_message("metar.raw", **(fields | changes)))
        assert db.execute("SELECT count(*) FROM metar_raw").fetchone()[0] == 3
        assert [row["event_id"] for row in db_sink.read_latest(db, NOW, end)] == ["b"]

        # A newer ingestion wins even when the previous source has a later observation.
        for minutes, event_id, code in (
            (2, "showcase-first-TEST-1", "TEST"),
            (3, "showcase-second-EHAM-2", "EHAM"),
            (4, "metar-live", "LIVE"),
        ):
            sample_fields = dict(
                fields,
                event_id=event_id,
                airport_id=code,
                event_time=NOW + timedelta(minutes=10 - minutes),
                ingested_at=NOW + timedelta(minutes=minutes),
            )
            db_sink.store(db, db_sink.Metar.model_validate(sample_fields))
            selected = db_sink.read_latest(db, NOW, end)
            expected = {"b", "metar-live"} if minutes == 4 else {event_id}
            assert {row["event_id"] for row in selected} == expected

        for rule, value, threshold, unit, code in [
            ("wind_gust", 35, 35, "kt", None),
            ("fog", None, None, None, "FG"),
        ]:
            msg = metar_message(
                "metar.alerts",
                event_id="b",
                event_time=NOW,
                processed_at=NOW,
                rule=rule,
                value=value,
                threshold=threshold,
                unit=unit,
                wx_code=code,
            )
            db_sink.persist(db, consumer, msg)
            db_sink.persist(db, consumer, msg)
        assert len(db_sink.read_alerts(db, NOW, end)) == 2
        assert db_sink.read_alerts(db, NOW, end, "EHAM", "fog")[0]["wx_code"] == "FG"
        assert not db_sink.read_alerts(db, NOW, end, "EDDF")

        for msg in (
            window(),
            window(avg_temperature_c=1, processed_at=NOW),
            window(is_final=True, avg_temperature_c=4),
            window(avg_temperature_c=5, processed_at=end),
        ):
            db_sink.persist(db, consumer, msg)
        (result,) = db_sink.read_stats(db, "EHAM", NOW, end)
        assert result["is_final"] and result["avg_temperature_c"] == 4
        assert result["avg_dewpoint_c"] is None


def test_bundled_airports_load_once():
    db = Mock()
    db.transaction.side_effect = lambda: nullcontext()
    db.execute.return_value.fetchone.side_effect = [None, (1,)]
    cursor = Mock()
    db.cursor.return_value = nullcontext(cursor)
    records = {}

    class Copy:
        def write_row(self, values):
            row = dict(zip(airports.FIELDS, values, strict=True))
            if row["icao_code"] in {"EHAM", "EGLL"}:
                records[row["icao_code"]] = row["iata_code"]

    cursor.copy.return_value = nullcontext(Copy())
    db_sink.initialize(db)
    assert records == {"EHAM": "AMS", "EGLL": "LHR"}
    db_sink.initialize(db)
    cursor.copy.assert_called_once()
    assert not any("DELETE FROM airports" in call.args[0] for call in db.execute.call_args_list)


@pytest.mark.skipif(os.getenv("TEST_PIREP_POSTGRES") != "1", reason="requires local PostgreSQL")
def test_ourairports_snapshot(tmp_path):
    import csv

    path = tmp_path / "airports.csv"
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(airports.FIELDS)
        writer.writerow(
            [
                1,
                "EHAM",
                "large_airport",
                "Schiphol",
                "Amsterdam",
                "NL",
                "EHAM",
                "AMS",
                "SHARED",
                52.3,
                4.7,
                -11,
            ]
        )
        writer.writerow(
            [2, "TEST", "small_airport", "Other", "", "NL", "", "", "SHARED", 51, 4, ""]
        )
    with db_sink.connect() as db:
        db.execute("SET search_path TO pg_temp")
        db_sink.initialize(db)
        assert airports.lookup(db, ["EHAM"])["EHAM"]["iata"] == "AMS"
        for _ in range(2):
            assert airports.import_csv(db, path) == 2
        db_sink.initialize(db)
        assert db.execute("SELECT count(*) FROM airports").fetchone() == (2,)
        found = airports.lookup(db, ["EHAM", "SHARED", "TEST", "UNKNOWN"])
        assert set(found) == {"EHAM", "TEST"}
        assert found["EHAM"]["elevation"] == -11
        assert found["TEST"]["iata"] is None
        path.write_text(",".join(airports.FIELDS) + "\n")
        with pytest.raises(ValueError):
            airports.import_csv(db, path)
        assert airports.lookup(db, ["EHAM"])["EHAM"]["iata"] == "AMS"
