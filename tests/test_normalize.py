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


def test_weather_layers(tmp_path):
    path = tmp_path / "weather.csv"
    path.write_text(
        "raw_text,sky_cover,cloud_base_ft_agl,sky_cover,cloud_base_ft_agl,"
        "sky_cover,cloud_base_ft_agl,sky_cover,cloud_base_ft_agl\n"
        "TEST VRB05KT,FEW,300,,,BKN,900,OVC,2000\n"
    )
    row = (
        AWC
        | next(rows(path))
        | dict(
            wind_dir_degrees="0",
            dewpoint_c="-4",
            flight_category="IFR",
            altim_in_hg="29.92",
            wx_string="-RA BR",
        )
    )
    event = normalize(row, NOW)
    assert event.wind_variable and event.wind_dir_degrees is None
    assert event.altimeter_hpa == 1013.2
    assert event.dewpoint_c == -4 and event.wx_string == "-RA BR"
    assert event.flight_category == "IFR"
    assert [(c.cover, c.base_ft_agl) for c in event.cloud_layers] == [
        ("FEW", 300),
        ("BKN", 900),
        ("OVC", 2000),
    ]
    assert normalize(AWC | {"flight_category": "null"}, NOW).flight_category is None
    assert Metar.model_validate_json(kafka_message(event)[2]) == event


def test_pirep_layers():
    row = dict(
        raw_text=REPORT,
        observation_time=AWC["observation_time"],
        latitude="",
        longitude="",
        aircraft_ref="B738",
        altitude_ft_msl="8000",
        turbulence_type="CAT",
        turbulence_intensity="MOD",
        turbulence_base_ft_msl="0",
        turbulence_freq="OCNL",
        turbulence_intensity_2="LGT",
        icing_intensity="NEG",
        icing_top_ft_msl="9000",
    )
    event = normalize(row, NOW)
    assert event.aircraft_ref == "B738" and event.altitude_ft_msl == 8000
    assert [layer.intensity for layer in event.turbulence] == ["MOD", "LGT"]
    assert event.turbulence[0].base_ft_msl == 0
    assert event.turbulence[0].frequency == "OCNL"
    assert event.icing[0].top_ft_msl == 9000
    assert Pirep.model_validate_json(kafka_message(event)[2]) == event
