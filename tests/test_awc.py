import gzip

import httpx
import pytest

from src.awc import FEEDS, fetch

CSV = b"""raw_text,observation_time,latitude,longitude,report_type
ORD UA /RM LIGHT,2026-12-20T10:00:00Z,40,-90,PIREP
ARP,2026-12-20T10:00:00Z,40,-90,AIREP
"""


@pytest.mark.parametrize(
    "file_gzip,http_gzip", [(False, False), (True, False), (False, True), (True, True)]
)
def test_fetch(file_gzip, http_gzip):
    def respond(request):
        assert request.url.path == "/cache/" + FEEDS["aircraft"]
        assert request.headers["accept-encoding"] == "identity"
        body = gzip.compress(CSV) if file_gzip else CSV
        if http_gzip:
            return httpx.Response(
                200, content=gzip.compress(body), headers={"Content-Encoding": "gzip"}
            )
        return httpx.Response(200, content=body)

    with httpx.Client(
        base_url="https://awc.invalid/cache/", transport=httpx.MockTransport(respond)
    ) as client:
        events, stats = fetch(client, "aircraft")
    assert stats["rows"] == 2
    assert stats["file"] == ("gzip" if file_gzip else "csv")
    assert len(events) == 1 and events[0].remarks == "LIGHT"


@pytest.mark.parametrize("status", [200, 302, 403])
def test_bad_response(status):
    def respond(request):
        return httpx.Response(status, content=b"<html>Error</html>", headers={"Location": "/other"})

    with httpx.Client(
        base_url="https://awc.invalid/cache/",
        transport=httpx.MockTransport(respond),
        follow_redirects=True,
    ) as client:
        with pytest.raises(ValueError if status == 200 else httpx.HTTPStatusError):
            fetch(client, "metar")


def test_metar_octet_stream():
    snapshot = (
        b"raw_text,observation_time,latitude,longitude,station_id,temp_c,"
        b"wind_speed_kt,wind_gust_kt,visibility_statute_mi\n"
        b"METAR EHAM 201030Z,2026-12-20T10:30:00Z,52.31,4.77,EHAM,2,12,,6+\n"
    )

    def respond(request):
        assert request.url.path == "/cache/" + FEEDS["metar"]
        return httpx.Response(
            200,
            content=gzip.compress(snapshot),
            headers={"Content-Type": "application/octet-stream"},
        )

    with httpx.Client(
        base_url="https://awc.invalid/cache/", transport=httpx.MockTransport(respond)
    ) as client:
        events, stats = fetch(client, "metar")
    assert stats["file"] == "gzip"
    assert len(events) == 1 and events[0].airport_id == "EHAM"
    assert events[0].visibility_is_lower_bound


@pytest.mark.parametrize("proxy", ["", "http://proxy.invalid"])
def test_live_client_settings(monkeypatch, proxy):
    from src.awc import awc_client

    monkeypatch.setenv("AWC_PROXY_URL", proxy)
    monkeypatch.setenv("AWC_BASE_URL", "https://awc.invalid/snapshots")
    monkeypatch.setenv("AWC_TIMEOUT_SECONDS", "17")
    with awc_client() as client:
        assert client.timeout.read == 17
        assert str(client.build_request("GET", FEEDS["metar"]).url) == (
            "https://awc.invalid/snapshots/metars.cache.csv.gz"
        )


def test_unquoted_commas_in_final_pirep_text():
    snapshot = (
        b"observation_time,latitude,longitude,report_type,raw_text\n"
        b"2026-12-20T10:00:00Z,40,-90,PIREP,ORD UA /RM LIGHT, THEN MOD, CLEAR\n"
    )
    transport = httpx.MockTransport(lambda request: httpx.Response(200, content=snapshot))
    with httpx.Client(base_url="https://awc.invalid/", transport=transport) as client:
        events, _ = fetch(client, "aircraft")
    assert events[0].raw_text == "ORD UA /RM LIGHT, THEN MOD, CLEAR"
    assert events[0].remarks == "LIGHT, THEN MOD, CLEAR"


def test_aircraft_bad_rows_do_not_block_valid_pireps(caplog):
    snapshot = (
        b"observation_time,latitude,longitude,report_type,raw_text\n"
        b"2026-12-20T10:00:00Z,40,-90,AIREP,ARP, EXTRA\n"
        b"2026-12-20T10:00:00Z,40,-90,Urgent PIREP,UUA, EXTRA\n"
        b"2026-12-20T10:00:00Z,40,-90,PIREP,ORD UA /RM LGT, THEN MOD\n"
        b"missing,columns\n"
        b"bad-date,40,-90,PIREP,UA\n"
        b"2026-12-20T10:01:00Z,40,-90,PIREP,ORD UA /RM LLWS\n"
    )
    transport = httpx.MockTransport(lambda request: httpx.Response(200, content=snapshot))
    with httpx.Client(base_url="https://awc.invalid/", transport=transport) as client:
        events, stats = fetch(client, "aircraft")
    assert [event.remarks for event in events] == ["LGT, THEN MOD", "LLWS"]
    assert stats["rejected"] == 2
    assert "rejected 2 malformed rows" in caplog.text


def test_aircraft_all_malformed_is_not_an_empty_success():
    snapshot = CSV.splitlines(keepends=True)[0] + b"bad,row\n"
    transport = httpx.MockTransport(lambda request: httpx.Response(200, content=snapshot))
    with httpx.Client(base_url="https://awc.invalid/", transport=transport) as client:
        with pytest.raises(ValueError, match="no valid PIREP"):
            fetch(client, "aircraft")
