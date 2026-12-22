"""Synthetic read models for UI development until PostgreSQL is available."""

import re
from datetime import UTC, datetime, timedelta

import pandas as pd

END = datetime(2026, 12, 12, 21, tzinfo=UTC)


# Hourly offsets from the latest temperature, dew point, wind, gust and QNH,
# followed by visibility in metres. The final hour uses each airport's visibility.
HOURLY = [
    (1, 0, 1, 2, 5, 9600),
    (0.5, 0, 2, 3, 5.2, 8900),
    (0, -0.5, 0, 1, 5.4, 8500),
    (-0.5, -1, 1, 1, 5.6, 8100),
    (-1, -1.5, 0, 0, 5.8, 7500),
    (-1.5, -2, 0, 1, 6, 6800),
    (-1, -1.5, 1, 2, 5.8, 5700),
    (-1.5, -2, 0, 1, 5.6, 4900),
    (-2, -2.5, 1, 2, 5.5, 4300),
    (-2, -2, 2, 3, 5.2, 3900),
    (-1.5, -2, 1, 2, 5, 4600),
    (-1, -1.5, 2, 3, 5.1, 5200),
    (0, -1, 1, 1, 5, 6100),
    (1, 0, 2, 3, 4.8, 7500),
    (2, 0.5, 3, 4, 4.6, 8600),
    (3, 1, 2, 4, 4.2, 9400),
    (4, 2, 4, 5, 3.8, 9800),
    (3.5, 1.5, 3, 4, 3.4, 9500),
    (3, 1, 2, 3, 3, 9200),
    (3.5, 2, 4, 5, 2.4, 8500),
    (2, 1, 0, 1, 2, 7200),
    (1.5, 0, 3, 4, 1.6, 5200),
    (1, -0.5, 1, 2, 0.8, 3800),
    (0.5, 0, 0, 0, 0, None),
]


def weather_alerts(layers, weather):
    """Simulate the processor's ceiling and weather rules for demo observations."""
    bases = [
        layer["base_ft_agl"]
        for layer in layers
        if layer["cover"] in {"BKN", "OVC"} and layer["base_ft_agl"] is not None
    ]
    if bases and min(bases) < 1000:
        yield "low_ceiling", min(bases), 1000, "ft_agl", None
    matches = {}
    for group in (weather or "").split():
        code = group.lstrip("+-")
        if code.startswith("TS"):
            matches.setdefault("thunderstorm", group)
        if code.startswith("FZRA"):
            matches.setdefault("freezing_rain", group)
        if group.startswith("+") and re.search("DZ|RA|SN|SG|PL|GR|GS|UP", code):
            matches.setdefault("heavy_precipitation", group)
        if code in {"FG", "FZFG", "MIFG", "BCFG", "PRFG"}:
            matches.setdefault("fog", group)
    for rule, group in matches.items():
        yield rule, None, None, None, group


def pilot_reports():
    """Add local remarks to the synthetic structured reports without using Kafka."""
    from .pirep_grammar import analyze_remarks

    reports = [
        dict(
            event_time=END - timedelta(minutes=25),
            lat=51.8,
            lon=3.9,
            altitude_ft_msl=8000,
            turbulence=[{"intensity": "MOD"}],
            icing=[],
            raw_text="EHAM UA /TM 2035 /FL080 /TB MOD",
        ),
        dict(
            event_time=END - timedelta(hours=2, minutes=10),
            lat=50.7,
            lon=6.2,
            altitude_ft_msl=6000,
            turbulence=[],
            icing=[{"intensity": "SEV"}],
            raw_text="EDKA UA /TM 1850 /FL060 /IC SEV",
        ),
    ]
    for minutes, code, lat, lon, altitude, remarks in (
        (40, "EHAM", 52.22, 4.65, 1500, "LIGHT RAIN ON FINAL"),
        (75, "EHAM", 52.40, 4.81, 900, "LLWS ON FINAL"),
        (105, "EGLL", 51.49, -0.62, 4000, "MOD TURB DURC"),
        (165, "EDDF", 50.12, 8.44, 7000, "LGT ICING DURD"),
        (220, "LFPG", 49.08, 2.71, 2000, "LOW VISIBILITY ON FINAL"),
        (280, "EHAM", 52.56, 5.01, 6500, "MOD ICING DURD"),
        (340, "EBBR", 50.83, 4.32, 3000, "LIGHT RAIN DURC"),
        (390, "EDDH", 53.71, 10.12, 5500, "SEV TURB DURD"),
    ):
        observed = END - timedelta(minutes=minutes)
        reports.append(
            dict(
                event_time=observed,
                lat=lat,
                lon=lon,
                altitude_ft_msl=altitude,
                raw_text=f"{code} UA /TM {observed:%H%M} /FL{altitude // 100:03d} /RM {remarks}",
                remarks=remarks,
                nlp=analyze_remarks(remarks),
            )
        )
    return sorted(reports, key=lambda report: report["event_time"], reverse=True)


def snapshots():
    # Latest measurements and 24 hourly aggregates from the demo processor.
    airports = [
        ("EHAM", 52.31, 4.77, 2, 20, 35, 800, False),
        ("EGLL", 51.47, -0.46, 7, 27, 32, 5000, False),
        ("EDDF", 50.03, 8.57, 4, 12, None, 9656.064, True),
        ("LFPG", 49.01, 2.55, 6, 9, None, 8500, False),
        ("EBBR", 50.90, 4.48, 3, 0, None, None, False),
        ("EDDH", 53.63, 9.99, 1, 16, 22, 4000, False),
    ]
    # Dew point, wind from, altimeter, category, weather and cloud bases (ft AGL).
    details = {
        "EHAM": (2, 270, 1010, "LIFR", "FG", [("OVC", 200)]),
        "EGLL": (6, 220, 1002, "MVFR", "+TSRA", [("SCT", 800), ("BKN", 1600)]),
        "EDDF": (0, 310, 1018, "VFR", None, [("FEW", 3500)]),
        "LFPG": (3, 180, 1015, "VFR", None, [("SCT", 2600)]),
        "EBBR": (None, None, None, None, None, []),
        "EDDH": (0, 350, 1008, "IFR", "-FZRA BR", [("BKN", 800)]),
    }
    countries = {"EHAM": "NL", "EGLL": "GB", "EDDF": "DE", "LFPG": "FR", "EBBR": "BE", "EDDH": "DE"}
    latest, stats = [], []
    for code, lat, lon, temp, wind, gust, vis, bound in airports:
        dewpoint, direction, pressure, category, weather, layers = details[code]
        latest.append(
            dict(
                airport_id=code,
                country=countries[code],
                municipality=None,
                event_id=f"demo-{code}",
                lat=lat,
                lon=lon,
                event_time=END - timedelta(minutes=10),
                temperature_c=temp,
                dewpoint_c=dewpoint,
                wind_dir_degrees=direction,
                wind_variable=False,
                altimeter_hpa=pressure,
                flight_category=category,
                wx_string=weather,
                cloud_layers=[dict(cover=cover, base_ft_agl=base) for cover, base in layers],
                wind_speed_kt=wind,
                wind_gust_kt=gust,
                visibility_m=vis,
                visibility_is_lower_bound=bound,
            )
        )
        for i, (temp_delta, dew_delta, wind_delta, gust_delta, qnh_delta, visibility) in enumerate(
            HOURLY
        ):
            start = END - timedelta(hours=len(HOURLY) - i)
            latest_hour = i == len(HOURLY) - 1
            stats.append(
                dict(
                    airport_id=code,
                    window_start=start,
                    window_end=start + timedelta(hours=1),
                    observation_count=2,
                    avg_temperature_c=temp + temp_delta,
                    avg_dewpoint_c=None if dewpoint is None else dewpoint + dew_delta,
                    max_wind_gust_kt=None if gust is None else gust + gust_delta,
                    avg_altimeter_hpa=None if pressure is None else pressure + qnh_delta,
                    max_wind_speed_kt=wind + wind_delta,
                    min_visibility_m=vis if latest_hour else visibility,
                    min_visibility_is_lower_bound=bound and latest_hour,
                    is_final=not latest_hour,
                    processed_at=start + timedelta(minutes=51 if latest_hour else 71),
                )
            )
    alerts = []
    for row in latest:
        events = list(weather_alerts(row["cloud_layers"], row["wx_string"]))
        for rule, field, limit in [
            ("wind_gust", "wind_gust_kt", 35),
            ("strong_wind", "wind_speed_kt", 25),
        ]:
            if row[field] is not None and row[field] >= limit:
                events.append((rule, row[field], limit, "kt", None))
        vis = row["visibility_m"]
        if vis is not None and not row["visibility_is_lower_bound"] and vis < 1000:
            events.append(("low_visibility", vis, 1000, "m", None))
        for rule, value, threshold, unit, group in events:
            alerts.append(
                dict(
                    airport_id=row["airport_id"],
                    event_id=row["event_id"],
                    event_time=row["event_time"],
                    rule=rule,
                    value=value,
                    threshold=threshold,
                    unit=unit,
                    wx_code=group,
                    processed_at=END - timedelta(minutes=9),
                )
            )
    return tuple(pd.DataFrame(rows) for rows in (latest, stats, alerts))
