from datetime import UTC, datetime
from pathlib import Path

import pytest

from src.processor.core import HourlyState, detect_alerts, window_key
from src.schemas import Metar, MetarAlert, MetarStats

SAMPLE = Path(__file__).resolve().parents[1] / "data" / "samples" / "metar.raw.jsonl"
HOUR = datetime(2026, 12, 12, 20, tzinfo=UTC)
NEXT_HOUR = datetime(2026, 12, 12, 21, tzinfo=UTC)
PROCESSED = datetime(2026, 12, 12, 22, tzinfo=UTC)


def observation(**fields):
    defaults = dict(
        event_id="control",
        airport_id="EHAM",
        event_time=HOUR,
        ingested_at=NEXT_HOUR,
        lat=None,
        lon=None,
        temperature_c=None,
        wind_speed_kt=None,
        wind_gust_kt=None,
        visibility_m=None,
        raw_text="EHAM 122000Z 27020G35KT 0800 FG OVC002 02/02 Q1010",
    )
    return Metar.model_validate(defaults | fields)


def snapshot(state, *, is_final=False):
    return state.to_stats(processed_at=PROCESSED, is_final=is_final)


def assert_alerts(event, expected):
    alerts = detect_alerts(event, processed_at=PROCESSED)
    assert len(alerts) == len(expected)
    assert {
        alert.rule: (alert.value, alert.threshold, alert.unit, alert.wx_code) for alert in alerts
    } == expected
    for alert in alerts:
        assert isinstance(alert, MetarAlert)
        assert (alert.event_id, alert.airport_id, alert.event_time, alert.processed_at) == (
            event.event_id,
            event.airport_id,
            event.event_time,
            PROCESSED,
        )
        assert MetarAlert.model_validate_json(alert.model_dump_json()) == alert


def test_existing_metar_examples():
    first, second, third = [
        Metar.model_validate_json(line) for line in SAMPLE.read_text().splitlines()
    ]
    state = HourlyState(window_key(first))
    state.add(first)
    initial = snapshot(state)
    state.add(second)
    assert (initial.observation_count, initial.avg_temperature_c) == (1, 2)
    assert snapshot(state) == MetarStats(
        airport_id="EHAM",
        window_start=HOUR,
        window_end=NEXT_HOUR,
        processed_at=PROCESSED,
        is_final=False,
        observation_count=2,
        avg_temperature_c=3,
        avg_dewpoint_c=None,
        avg_altimeter_hpa=None,
        max_wind_speed_kt=20,
        max_wind_gust_kt=35,
        min_visibility_m=800,
        min_visibility_is_lower_bound=False,
    )
    final = snapshot(state, is_final=True)
    assert final == snapshot(state).model_copy(update={"is_final": True})
    assert MetarStats.model_validate_json(final.model_dump_json()) == final
    assert window_key(third) == ("EHAM", NEXT_HOUR)
    next_state = HourlyState(window_key(third))
    next_state.add(third)
    assert snapshot(next_state).max_wind_speed_kt == 0
    assert snapshot(next_state).max_wind_gust_kt is None

    assert_alerts(
        first,
        {"low_visibility": (800, 1000, "m", None), "wind_gust": (35, 35, "kt", None)},
    )
    assert_alerts(second, {})
    assert_alerts(third, {})
    enriched = Metar.model_validate(
        first.model_dump()
        | {"wx_string": "FG", "cloud_layers": [{"cover": "OVC", "base_ft_agl": 200}]}
    )
    assert_alerts(
        enriched,
        {
            "low_visibility": (800, 1000, "m", None),
            "wind_gust": (35, 35, "kt", None),
            "low_ceiling": (200, 1000, "ft_agl", None),
            "fog": (None, None, None, "FG"),
        },
    )


def test_incremental_stats_with_independent_missing_measurements():
    state = HourlyState(("EHAM", HOUR))
    events = [
        observation(event_id="missing", visibility_is_lower_bound=True),
        observation(event_id="zero", temperature_c=0, wind_speed_kt=0, wind_gust_kt=0),
        observation(event_id="partial", dewpoint_c=2, altimeter_hpa=1010, visibility_m=2000),
        observation(event_id="wind", temperature_c=-4, wind_speed_kt=20, wind_gust_kt=35),
        observation(
            event_id="last", dewpoint_c=3, altimeter_hpa=1012, wind_speed_kt=12, visibility_m=0
        ),
        observation(event_id="dewpoint-only", dewpoint_c=4),
        observation(event_id="altimeter-only", altimeter_hpa=1014),
    ]
    expected = [
        (1, None, None, None, None, None, None),
        (2, 0, None, None, 0, 0, None),
        (3, 0, 2, 1010, 0, 0, 2000),
        (4, -2, 2, 1010, 20, 35, 2000),
        (5, -2, 2.5, 1011, 20, 35, 0),
        (6, -2, 3, 1011, 20, 35, 0),
        (7, -2, 3, 1012, 20, 35, 0),
    ]
    for event, values in zip(events, expected, strict=True):
        state.add(event)
        stats = snapshot(state)
        assert (
            stats.observation_count,
            stats.avg_temperature_c,
            stats.avg_dewpoint_c,
            stats.avg_altimeter_hpa,
            stats.max_wind_speed_kt,
            stats.max_wind_gust_kt,
            stats.min_visibility_m,
        ) == values
        assert not stats.min_visibility_is_lower_bound


def test_windows_use_airport_and_observation_hour():
    last_in_hour = observation(
        event_id="last", event_time="2026-12-12T21:59:59.999999+01:00", temperature_c=8
    )
    next_hour = observation(
        event_id="next", event_time="2026-12-12T22:00:00+01:00", temperature_c=10
    )
    other_airport = observation(event_id="other", airport_id="EDDF", temperature_c=-2)
    first_in_hour = observation(event_id="first", temperature_c=0)
    windows = {
        ("EHAM", HOUR): HourlyState(("EHAM", HOUR)),
        ("EHAM", NEXT_HOUR): HourlyState(("EHAM", NEXT_HOUR)),
        ("EDDF", HOUR): HourlyState(("EDDF", HOUR)),
    }
    assert window_key(last_in_hour) == ("EHAM", HOUR)
    assert window_key(next_hour) == ("EHAM", NEXT_HOUR)
    for event in [last_in_hour, next_hour, other_airport, first_in_hour]:
        windows[window_key(event)].add(event)

    for key, (count, temperature) in {
        ("EHAM", HOUR): (2, 4),
        ("EHAM", NEXT_HOUR): (1, 10),
        ("EDDF", HOUR): (1, -2),
    }.items():
        stats = snapshot(windows[key])
        assert (stats.airport_id, stats.window_start) == key
        assert (stats.observation_count, stats.avg_temperature_c) == (count, temperature)

    first_window = windows["EHAM", HOUR]
    before = snapshot(first_window)
    for wrong_window in [next_hour, other_airport]:
        with pytest.raises(ValueError, match="different airport or hour"):
            first_window.add(wrong_window)
    assert snapshot(first_window) == before


def test_min_visibility_prefers_exact_value_only_at_a_tie():
    state = HourlyState(("EHAM", HOUR))
    updates = [
        ((9656.064, True), (9656.064, True)),
        ((12000, False), (9656.064, True)),
        ((9656.064, False), (9656.064, False)),
        ((9656.064, True), (9656.064, False)),
        ((8000, True), (8000, True)),
        ((0, False), (0, False)),
    ]
    for index, ((distance, bound), expected) in enumerate(updates):
        state.add(
            observation(
                event_id=f"visibility-{index}",
                visibility_m=distance,
                visibility_is_lower_bound=bound,
            )
        )
        stats = snapshot(state)
        assert (stats.min_visibility_m, stats.min_visibility_is_lower_bound) == expected


def test_numeric_thresholds_exclude_visibility_and_ceiling_at_1000():
    event = observation(
        visibility_m=1000,
        wind_speed_kt=24.99,
        wind_gust_kt=34.99,
        cloud_layers=[
            {"cover": "SCT", "base_ft_agl": 200},
            {"cover": "FEW", "base_ft_agl": 100},
            {"cover": "BKN", "base_ft_agl": 1000},
            {"cover": "OVC"},
        ],
        wx_string="VCTS VCFG BR -RA FZDZ +FC",
        flight_category="LIFR",
    )
    assert_alerts(event, {})
    assert_alerts(observation(visibility_m=1, visibility_is_lower_bound=True), {})
    assert_alerts(
        observation(visibility_m=0, cloud_layers=[{"cover": "OVC", "base_ft_agl": 0}]),
        {"low_visibility": (0, 1000, "m", None), "low_ceiling": (0, 1000, "ft_agl", None)},
    )


def test_all_rules_can_fire_together_and_keep_the_first_matching_group():
    event = observation(
        visibility_m=999.99,
        wind_speed_kt=25,
        wind_gust_kt=35,
        cloud_layers=[
            {"cover": "OVC", "base_ft_agl": 999.99},
            {"cover": "BKN", "base_ft_agl": 600},
            {"cover": "FEW", "base_ft_agl": 100},
            {"base_ft_agl": 200},
        ],
        wx_string="  VCTS +TSRA  TS +FZRA -FZRA +SN\t-MIFG FZFG VCFG ",
        flight_category="VFR",
    )
    assert_alerts(
        event,
        {
            "low_visibility": (999.99, 1000, "m", None),
            "strong_wind": (25, 25, "kt", None),
            "wind_gust": (35, 35, "kt", None),
            "low_ceiling": (600, 1000, "ft_agl", None),
            "thunderstorm": (None, None, None, "+TSRA"),
            "freezing_rain": (None, None, None, "+FZRA"),
            "heavy_precipitation": (None, None, None, "+TSRA"),
            "fog": (None, None, None, "-MIFG"),
        },
    )


def test_nonfinite_cloud_base_does_not_hide_known_ceiling():
    event = observation(
        cloud_layers=[
            {"cover": "BKN", "base_ft_agl": float("-inf")},
            {"cover": "OVC", "base_ft_agl": 999.99},
        ]
    )
    assert_alerts(event, {"low_ceiling": (999.99, 1000, "ft_agl", None)})


@pytest.mark.parametrize(
    ("group", "rules"),
    [
        ("TS", ("thunderstorm",)),
        ("-TSSN", ("thunderstorm",)),
        ("-FZRA", ("freezing_rain",)),
        ("+FZRA", ("freezing_rain", "heavy_precipitation")),
    ],
)
def test_thunderstorm_and_freezing_rain_groups(group, rules):
    assert_alerts(observation(wx_string=group), {rule: (None, None, None, group) for rule in rules})


@pytest.mark.parametrize("group", ["FG", "-FZFG", "+MIFG", "BCFG", "PRFG"])
def test_fog_variants(group):
    assert_alerts(observation(wx_string=group), {"fog": (None, None, None, group)})


@pytest.mark.parametrize("group", ["+DZ", "+SHRA", "+SN", "+SG", "+PL", "+GR", "+GS", "+UP"])
def test_heavy_precipitation_variants(group):
    assert_alerts(observation(wx_string=group), {"heavy_precipitation": (None, None, None, group)})
