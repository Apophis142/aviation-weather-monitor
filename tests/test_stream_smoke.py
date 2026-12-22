"""Opt-in local pipeline test. No network calls outside Kafka and PostgreSQL."""

import gzip
import os
import time
from contextlib import closing, nullcontext
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from dotenv import load_dotenv
from streamlit.testing.v1 import AppTest

from src import db_sink, nlp_worker, producer
from src.schemas import Metar, MetarAlert, MetarStats

pytestmark = pytest.mark.skipif(
    os.getenv("TEST_STREAM_SMOKE") != "1", reason="requires local Kafka and PostgreSQL"
)


def test_pipeline(tmp_path, monkeypatch):
    load_dotenv()
    monkeypatch.setenv("DASHBOARD_MODE", "live")
    config = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]}
    prefix = f"smoke-{uuid4().hex}."
    topics = {prefix + name: spec for name, spec in db_sink.TOPICS.items()}
    monkeypatch.setattr(db_sink, "TOPICS", topics)
    admin = AdminClient(config)
    created = []
    consumer = Consumer(
        {
            **config,
            "group.id": prefix + "sink",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )
    worker = Consumer(
        {
            **config,
            "group.id": prefix + "nlp",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    sender = Producer({**config, "enable.idempotence": True, "message.timeout.ms": 10000})
    original = producer.kafka_message

    def route(event):
        topic, key, payload = original(event)
        return prefix + topic, key, payload

    monkeypatch.setattr(producer, "kafka_message", route)

    now = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=2)

    def respond(request):
        header = "raw_text,observation_time,latitude,longitude,"
        if request.url.path.endswith("metars.cache.csv.gz"):
            header += "station_id,temp_c,wind_speed_kt,wind_gust_kt,visibility_statute_mi"
            row = f"TEST EHAM {wind}KT,{now.isoformat()},52.31,4.77,EHAM,3,{wind},36,4"
        else:
            header += "report_type,turbulence_intensity"
            row = f"TEST UA /TB MOD /RM LLWS ON FINAL,{now.isoformat()},52.31,4.77,PIREP,MOD"
        return httpx.Response(200, content=gzip.compress(f"{header}\n{row}\n".encode()))

    def drain(db, expected):
        deadline = time.monotonic() + 25
        messages = []
        while len(messages) < expected and time.monotonic() < deadline:
            msg = consumer.poll(1)
            if msg is not None:
                db_sink.persist(db, consumer, msg)
                messages.append(msg)
        assert len(messages) == expected
        return messages

    try:
        for name in topics:
            admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[
                name
            ].result(15)
            created.append(name)
        consumer.subscribe(created)
        worker.subscribe([prefix + "pirep.raw"])
        with (
            db_sink.connect() as db,
            httpx.Client(
                base_url="https://awc.invalid/", transport=httpx.MockTransport(respond)
            ) as client,
            closing(producer.open_state(tmp_path / "sent.sqlite3")) as state,
        ):
            db.execute("SET search_path TO pg_temp")
            db_sink.initialize(db)
            monkeypatch.setattr(db_sink, "connect", lambda: nullcontext(db))
            app = AppTest.from_file("../src/dashboard.py", default_timeout=20)
            for cycle, wind in enumerate((12, 12, 30)):
                assert producer.poll_once(client, sender, state)
                if cycle == 1:
                    assert consumer.poll(1) is None
                    assert state.execute("SELECT count(*) FROM sent").fetchone()[0] == 2
                    continue
                raw = drain(db, 2 if cycle == 0 else 1)
                if cycle == 0:
                    report = worker.poll(15)
                    assert report is not None
                    nlp_worker.process(
                        worker, sender, report, output_topic=prefix + "pirep.enriched"
                    )
                    drain(db, 1)
                msg = next(m for m in raw if m.topic() == prefix + "metar.raw")
                event = Metar.model_validate_json(msg.value())
                assert event.wind_speed_kt == wind
                # Fixed fixtures represent the missing processor, not its aggregation logic.
                start = now.replace(minute=0, second=0)
                stats = MetarStats(
                    airport_id="EHAM",
                    window_start=start,
                    window_end=start + timedelta(hours=1),
                    processed_at=datetime.now(UTC),
                    observation_count=1 if not cycle else 2,
                    avg_temperature_c=3,
                    avg_dewpoint_c=1,
                    avg_altimeter_hpa=1010,
                    max_wind_gust_kt=36,
                    max_wind_speed_kt=wind,
                    min_visibility_m=6437.376,
                    min_visibility_is_lower_bound=False,
                    is_final=False,
                )
                sender.produce(prefix + "metar.stats", key="EHAM", value=stats.model_dump_json())
                if cycle:
                    alert = MetarAlert(
                        airport_id="EHAM",
                        event_time=event.event_time,
                        processed_at=datetime.now(UTC),
                        event_id=event.event_id,
                        rule="strong_wind",
                        value=30,
                        threshold=25,
                        unit="kt",
                    )
                    sender.produce(
                        prefix + "metar.alerts", key="EHAM", value=alert.model_dump_json()
                    )
                assert sender.flush(15) == 0
                drain(db, 2 if cycle else 1)
                assert (
                    db_sink.read_stats(db, "EHAM", start, start + timedelta(hours=1))[0][
                        "max_wind_speed_kt"
                    ]
                    == wind
                )
                app.run()
                assert not app.exception and not app.error
                assert len(app.get("plotly_chart")) == 6
                assert any("Сдвиг ветра (NLP)" in m.value for m in app.markdown)
                assert any("Заход на посадку" in m.value for m in app.markdown)
                assert any("Турбулентность" in m.value for m in app.markdown)
                assert any("Ветер 30 уз. ≥ 25 уз." in m.value for m in app.markdown) == bool(cycle)
            assert db.execute("SELECT count(*) FROM metar_raw").fetchone()[0] == 2
            assert db.execute("SELECT count(*) FROM pirep_raw").fetchone()[0] == 1
    finally:
        worker.close()
        consumer.close()
        if created:
            for future in admin.delete_topics(created).values():
                future.result(15)
