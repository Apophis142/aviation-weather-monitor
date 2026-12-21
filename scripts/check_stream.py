"""Check AWC → Kafka → PostgreSQL using saved snapshots or the configured AWC client."""

import argparse
import logging
import os
import time
from contextlib import ExitStack, closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
from confluent_kafka import Consumer, KafkaException, Producer
from dotenv import load_dotenv

from src import db_sink, producer
from src.awc import FEEDS, awc_client, fetch


def log(text):
    print(f"{datetime.now(UTC):%H:%M:%S} UTC | {text}", flush=True)


def saved_client(directory):
    def respond(request):
        path = directory / request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(200, content=path.read_bytes())

    return httpx.Client(
        base_url="https://snapshot.invalid/", transport=httpx.MockTransport(respond)
    )


def drain(db, sink, timeout=120):
    deadline = time.monotonic() + timeout
    count = 0
    while time.monotonic() < deadline:
        msg = sink.poll(1 if count else 5)
        if msg is None:
            if sink.assignment():
                return count
            continue
        db_sink.persist(db, sink, msg)
        count += 1
        if count % 1000 == 0:
            log(f"DB sink | обработано {count}")
    raise TimeoutError("DB sink")


def report(db, expected):
    ok = True
    for table, ids in expected.items():
        stored = db.execute(
            f"SELECT count(*) FROM {table} WHERE event_id = ANY(%s)", (list(ids),)
        ).fetchone()[0]
        log(f"{table} | в PostgreSQL {stored}/{len(ids)} уникальных событий снимка")
        ok &= stored == len(ids)
    end = datetime.now(UTC)
    start = end - timedelta(hours=24)
    stations = db_sink.read_latest(db, start, end)
    reports = db_sink.read_reports(db, start, end)
    log(f"Выборка дашборда за 24 ч | станций {len(stations)}, PIREP {len(reports)}")
    if not ok:
        raise RuntimeError("Missing events")


def reason(error):
    # Avoid logging exception messages, which can include URLs, payloads or credentials.
    if isinstance(error, httpx.HTTPStatusError):
        return f"HTTP {error.response.status_code}"
    if isinstance(error, KafkaException):
        return error.args[0].name()
    cause = error
    while cause.__cause__ is not None:
        cause = cause.__cause__
    errno = getattr(cause, "errno", None)
    suffix = f" ({type(cause).__name__}, errno={errno})" if errno is not None else ""
    return type(error).__name__ + suffix


def run(args):
    stage = "настройки"
    try:
        load_dotenv(".env")
        settings = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"], "log_level": 0}
        directory = Path("data/local")
        state_path = (
            Path(os.getenv("PRODUCER_STATE_PATH", "data/local/producer.sqlite3"))
            if args.live
            else directory / "check-stream-snapshots.sqlite3"
        )
        mode = "AWC" if args.live else "локальные файлы"
        log(f"Источник: {mode} | циклов {args.cycles}, интервал {args.interval} с")
        with ExitStack() as stack:
            client = stack.enter_context(awc_client() if args.live else saved_client(directory))
            state = stack.enter_context(closing(producer.open_state(state_path)))
            stage = "PostgreSQL"
            db = stack.enter_context(db_sink.connect())
            db_sink.initialize(db)
            stage = "Kafka"
            sender = Producer({**settings, "enable.idempotence": True, "message.timeout.ms": 30000})
            sink = Consumer(
                {
                    **settings,
                    "group.id": "db-sink-pirep-raw-v1",
                    "enable.auto.commit": False,
                    "enable.auto.offset.store": False,
                    "auto.offset.reset": "earliest",
                    "allow.auto.create.topics": False,
                }
            )
            stack.callback(sink.close)
            sink.subscribe(["metar.raw", "pirep.raw"])
            for index in range(args.cycles):
                log(f"Цикл {index + 1}/{args.cycles}")
                expected = {}
                for feed in FEEDS:
                    stage = f"{mode} / {feed}"
                    events, _ = fetch(client, feed)
                    newest = max((event.event_time for event in events), default=None)
                    stage = f"Kafka / {feed}"
                    sent = producer.publish(sender, state, events)
                    expected["metar_raw" if feed == "metar" else "pirep_raw"] = {
                        event.event_id for event in events
                    }
                    log(
                        f"{feed} | получено {len(events)}, отправлено {sent}, "
                        f"повторов {len(events) - sent}, последнее наблюдение {newest}"
                    )
                stage = "Kafka → PostgreSQL"
                log(f"DB sink | подтверждено {drain(db, sink)} сообщений")
                stage = "проверка PostgreSQL"
                report(db, expected)
                if index + 1 < args.cycles:
                    time.sleep(args.interval)
        log("OK | все снимки проверены")
        return 0
    except KeyboardInterrupt:
        log("Остановлено вручную")
        return 130
    except (Exception, SystemExit) as exc:
        log(f"ОШИБКА | {stage} | {reason(exc)}")
        return 1


if __name__ == "__main__":
    logging.basicConfig(level=logging.CRITICAL)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", help="Запрашивать оба снимка у AWC")
    parser.add_argument("--cycles", type=int, default=3)
    parser.add_argument("--interval", type=int, default=60, help="Пауза между циклами в секундах")
    args = parser.parse_args()
    if args.cycles < 1 or args.interval < 1:
        parser.error("Нужны положительные значения --cycles и --interval")
    raise SystemExit(run(args))
