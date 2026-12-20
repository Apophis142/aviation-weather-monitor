"""Synthetic read models for UI development until PostgreSQL is available."""

from datetime import UTC, datetime, timedelta

import pandas as pd

END = datetime(2026, 12, 12, 21, tzinfo=UTC)


def snapshots():
    # Latest measurements and six hourly aggregates from the demo processor.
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
        "EGLL": (6, 220, 1002, "MVFR", "-RA", [("SCT", 800), ("BKN", 1600)]),
        "EDDF": (0, 310, 1018, "VFR", None, [("FEW", 3500)]),
        "LFPG": (3, 180, 1015, "VFR", None, [("SCT", 2600)]),
        "EBBR": (None, None, None, None, None, []),
        "EDDH": (0, 350, 1008, "IFR", "-SN BR", [("BKN", 800)]),
    }
    latest, stats = [], []
    for code, lat, lon, temp, wind, gust, vis, bound in airports:
        dewpoint, direction, pressure, category, weather, layers = details[code]
        latest.append(
            dict(
                airport_id=code,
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
        for i in range(6):
            start = END - timedelta(hours=6 - i)
            stats.append(
                dict(
                    airport_id=code,
                    window_start=start,
                    window_end=start + timedelta(hours=1),
                    observation_count=2,
                    avg_temperature_c=temp + [3, 3.5, 2, 1.5, 1, 0.5][i],
                    max_wind_speed_kt=wind + [2, 4, 0, 3, 1, 0][i],
                    min_visibility_m=vis if i == 5 else [9200, 8500, 7200, 5200, 3800][i],
                    min_visibility_is_lower_bound=bound and i == 5,
                    is_final=i < 5,
                    processed_at=start + timedelta(minutes=71 if i < 5 else 51),
                )
            )
    alerts = []
    for code, rule, value, threshold, unit in [
        ("EHAM", "wind_gust", 35, 35, "kt"),
        ("EHAM", "low_visibility", 800, 1000, "m"),
        ("EGLL", "strong_wind", 27, 25, "kt"),
    ]:
        alerts.append(
            dict(
                airport_id=code,
                event_id=f"demo-{code}",
                event_time=END - timedelta(minutes=10),
                rule=rule,
                value=value,
                threshold=threshold,
                unit=unit,
                processed_at=END - timedelta(minutes=9),
            )
        )
    return tuple(pd.DataFrame(rows) for rows in (latest, stats, alerts))
