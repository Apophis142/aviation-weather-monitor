import gzip
from contextlib import closing

import httpx
import pytest

from src.awc import fetch
from src.producer import open_state, poll_once, publish
from src.schemas import Metar, Pirep

METAR = b"""raw_text,observation_time,latitude,longitude,station_id,temp_c,wind_speed_kt,wind_gust_kt,visibility_statute_mi
METAR EHAM,2026-12-20T10:30:00Z,52,4,EHAM,2,12,,6+
METAR EHAM,2026-12-20T10:30:00Z,52,4,EHAM,2,12,,6+
"""
AIR = b"""raw_text,observation_time,latitude,longitude,report_type
ORD UA /RM LIGHT,2026-12-20T10:00:00Z,40,-90,PIREP
ARP,2026-12-20T10:00:00Z,40,-90,AIREP
"""


class Broker:
    def __init__(self):
        self.messages = []
        self.pending = []
        self.fail = False

    def poll(self, timeout):
        pass

    def produce(self, topic, key, value, on_delivery):
        self.messages.append((topic, key, value))
        self.pending.append(on_delivery)

    def flush(self, timeout):
        for callback in self.pending:
            callback("failed" if self.fail else None, None)
            self.fail = False
        self.pending.clear()
        return 0


def respond(request):
    body = METAR if "metars" in request.url.path else AIR
    return httpx.Response(200, content=gzip.compress(body))


def test_restart_and_keys(tmp_path):
    broker = Broker()
    with httpx.Client(
        base_url="https://awc.invalid/cache/", transport=httpx.MockTransport(respond)
    ) as client:
        for _ in range(2):
            with closing(open_state(tmp_path / "ids.db")) as db:
                assert poll_once(client, broker, db)
    metar, pirep = broker.messages
    assert metar[:2] == ("metar.raw", b"EHAM")
    assert Metar.model_validate_json(metar[2]).temperature_c == 2
    assert pirep[:2] == ("pirep.raw", Pirep.model_validate_json(pirep[2]).event_id.encode())


def test_retry_partial_delivery(tmp_path):
    broker = Broker()
    broker.fail = True
    with closing(open_state(tmp_path / "ids.db")) as db:
        with httpx.Client(
            base_url="https://awc.invalid/cache/", transport=httpx.MockTransport(respond)
        ) as client:
            event = fetch(client, "metar")[0][0]
        events = [event, event.model_copy(update={"event_id": "correction"})]
        with pytest.raises(RuntimeError, match="1/2"):
            publish(broker, db, events)
        assert publish(broker, db, events) == 1
        assert broker.messages[-1] == broker.messages[0]
        assert publish(broker, db, events) == 0


def test_bad_metar_does_not_block_pirep(tmp_path):
    def bad_metar(request):
        if "metars" in request.url.path:
            return httpx.Response(503)
        return respond(request)

    broker = Broker()
    with (
        closing(open_state(tmp_path / "ids.db")) as db,
        httpx.Client(
            base_url="https://awc.invalid/cache/", transport=httpx.MockTransport(bad_metar)
        ) as client,
    ):
        assert not poll_once(client, broker, db)
        assert [msg[0] for msg in broker.messages] == ["pirep.raw"]
