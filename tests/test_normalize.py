import struct
from datetime import UTC, datetime, timedelta
from zipfile import ZipFile

import pytest

from src.normalize import kafka_message, normalize, rows
from src.schemas import Metar, Pirep

NOW = datetime(2026, 12, 20, 12, tzinfo=UTC)
AWC = {
    "observation_time": "2026-12-20T11:30:00+01:00",
    "raw_text": "METAR KQFB 201030Z AUTO",
    "latitude": "-99.9900",
    "longitude": "-99.9900",
    "station_id": "KQFB",
    "temp_c": "-2",
    "wind_speed_kt": "0",
    "wind_gust_kt": "",
    "visibility_statute_mi": "6+",
}
REPORT = "ORD UA /OV ORD /RM MOD TURB +/-10 KT"
IEM = {"VALID": "202612201030", "REPORT": REPORT, "LAT": "None", "LON": "-90"}


def test_metar():
    event = normalize(AWC, NOW)
    assert event.lat is event.lon is event.wind_gust_kt is None
    assert event.wind_speed_kt == 0
    assert event.temperature_c == -2
    assert event.visibility_is_lower_bound
    assert event.visibility_m == pytest.approx(9656.064)
    assert normalize(AWC | {"visibility_statute_mi": ""}, NOW).visibility_m is None
    topic, key, payload = kafka_message(event)
    assert (topic, key) == ("metar.raw", "KQFB")
    assert Metar.model_validate_json(payload) == event
    assert normalize(AWC, NOW + timedelta(hours=1)).event_id == event.event_id
    assert normalize(AWC | {"raw_text": "METAR KQFB COR"}, NOW).event_id != event.event_id


def test_pirep_sources():
    row = dict(
        report_type="PIREP",
        raw_text=REPORT,
        latitude="",
        longitude="",
        observation_time=AWC["observation_time"],
    )
    event = normalize(row, NOW)
    assert event == normalize(IEM, NOW)
    assert event.airport_id is None
    assert event.remarks == "MOD TURB +/-10 KT"
    assert normalize(row | {"report_type": "AIREP"}, NOW) is None
    assert normalize(IEM | {"REPORT": "ORD UA /TB NEG"}, NOW).remarks is None
    topic, key, payload = kafka_message(event)
    assert (topic, key) == ("pirep.raw", event.event_id)
    assert Pirep.model_validate_json(payload) == event


def test_legacy_dbf(tmp_path):
    path = tmp_path / "reports.zip"
    fields = b"".join(struct.pack("<11sc4xB15x", k.encode(), b"C", len(v)) for k, v in IEM.items())
    data = "".join(IEM.values()).encode()
    header = struct.pack("<4xIHH20x", 2, 33 + len(fields), len(data) + 1)
    with ZipFile(path, "w") as archive:
        archive.writestr("reports.dbf", header + fields + b"\r*" + data + b" " + data)
    assert list(rows(path)) == [IEM]
