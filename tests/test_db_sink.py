import os
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest

from src import db_sink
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
