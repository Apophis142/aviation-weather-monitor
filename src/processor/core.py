"""Hourly statistics and per-observation warnings for validated METAR data."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from math import isfinite
from operator import ge, lt

from src.schemas import Metar, MetarAlert, MetarStats

type WindowKey = tuple[str, datetime]

FOG_CODES = {"FG", "FZFG", "MIFG", "BCFG", "PRFG"}
PRECIPITATION_CODES = {"DZ", "RA", "SN", "SG", "PL", "GR", "GS", "UP"}


def window_key(observation: Metar) -> WindowKey:
    """Return the airport and the start of the observation's UTC hour."""
    start = observation.event_time.replace(minute=0, second=0, microsecond=0)
    return observation.airport_id, start


@dataclass(slots=True)
class _Mean:
    total: float = 0.0
    count: int = 0

    def add(self, value: float | None) -> None:
        if value is not None:
            self.total += value
            self.count += 1

    def value(self) -> float | None:
        return self.total / self.count if self.count else None


@dataclass(slots=True)
class HourlyState:
    """Caller-owned accumulator for one airport and hour."""

    key: WindowKey
    observation_count: int = field(init=False, default=0)
    _temperature: _Mean = field(init=False, default_factory=_Mean)
    _dewpoint: _Mean = field(init=False, default_factory=_Mean)
    _altimeter: _Mean = field(init=False, default_factory=_Mean)
    _max_wind_speed: float | None = field(init=False, default=None)
    _max_wind_gust: float | None = field(init=False, default=None)
    _min_visibility: tuple[float, bool] | None = field(init=False, default=None)

    def add(self, observation: Metar) -> None:
        """Update the window with one unique observation belonging to this key."""
        if window_key(observation) != self.key:
            raise ValueError("METAR belongs to a different airport or hour")

        self.observation_count += 1
        self._temperature.add(observation.temperature_c)
        self._dewpoint.add(observation.dewpoint_c)
        self._altimeter.add(observation.altimeter_hpa)

        wind_speed = observation.wind_speed_kt
        if wind_speed is not None and (
            self._max_wind_speed is None or wind_speed > self._max_wind_speed
        ):
            self._max_wind_speed = wind_speed
        gust = observation.wind_gust_kt
        if gust is not None and (self._max_wind_gust is None or gust > self._max_wind_gust):
            self._max_wind_gust = gust
        if observation.visibility_m is not None:
            # At equal distances, an exact measurement sorts before a lower bound.
            visibility = observation.visibility_m, observation.visibility_is_lower_bound
            if self._min_visibility is None or visibility < self._min_visibility:
                self._min_visibility = visibility

    def to_stats(self, *, processed_at: datetime, is_final: bool) -> MetarStats:
        """Build a snapshot after at least one observation has been added."""
        airport_id, start = self.key
        visibility, is_lower_bound = self._min_visibility or (None, False)
        return MetarStats(
            airport_id=airport_id,
            window_start=start,
            window_end=start + timedelta(hours=1),
            observation_count=self.observation_count,
            avg_temperature_c=self._temperature.value(),
            avg_dewpoint_c=self._dewpoint.value(),
            avg_altimeter_hpa=self._altimeter.value(),
            max_wind_speed_kt=self._max_wind_speed,
            max_wind_gust_kt=self._max_wind_gust,
            min_visibility_m=visibility,
            min_visibility_is_lower_bound=is_lower_bound,
            is_final=is_final,
            processed_at=processed_at,
        )


def detect_alerts(observation: Metar, *, processed_at: datetime) -> list[MetarAlert]:
    """Return one alert per matching rule, keeping the first matching weather group."""
    ceiling = min(
        (
            layer.base_ft_agl
            for layer in observation.cloud_layers
            if layer.cover in {"BKN", "OVC"}
            and layer.base_ft_agl is not None
            and isfinite(layer.base_ft_agl)
        ),
        default=None,
    )
    visibility = None if observation.visibility_is_lower_bound else observation.visibility_m
    numeric_rules = (
        ("low_visibility", visibility, lt, 1000, "m"),
        ("strong_wind", observation.wind_speed_kt, ge, 25, "kt"),
        ("wind_gust", observation.wind_gust_kt, ge, 35, "kt"),
        ("low_ceiling", ceiling, lt, 1000, "ft_agl"),
    )
    common = {
        "airport_id": observation.airport_id,
        "event_id": observation.event_id,
        "event_time": observation.event_time,
        "processed_at": processed_at,
    }
    alerts = [
        MetarAlert(rule=rule, value=value, threshold=threshold, unit=unit, **common)
        for rule, value, compare, threshold, unit in numeric_rules
        if value is not None and compare(value, threshold)
    ]

    weather_matches = {}
    for group in (observation.wx_string or "").split():
        code = group[1:] if group.startswith(("+", "-")) else group
        if code.startswith("TS"):
            weather_matches.setdefault("thunderstorm", group)
        if code.startswith("FZRA"):
            weather_matches.setdefault("freezing_rain", group)
        if group.startswith("+") and any(precip in code for precip in PRECIPITATION_CODES):
            weather_matches.setdefault("heavy_precipitation", group)
        if code in FOG_CODES:
            weather_matches.setdefault("fog", group)

    alerts.extend(
        MetarAlert(rule=rule, value=None, threshold=None, unit=None, wx_code=group, **common)
        for rule, group in weather_matches.items()
    )
    return alerts
