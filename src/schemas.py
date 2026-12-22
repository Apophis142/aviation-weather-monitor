"""Kafka contracts shared with the streaming processor."""

from datetime import UTC, timedelta
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator


class Observation(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, str_strip_whitespace=True)

    event_id: str = Field(min_length=1)
    event_time: AwareDatetime
    ingested_at: AwareDatetime
    lat: float | None = Field(ge=-90, le=90)
    lon: float | None = Field(ge=-180, le=180)
    raw_text: str = Field(min_length=1)

    @field_validator("event_time", "ingested_at")
    @classmethod
    def utc(cls, value: AwareDatetime) -> AwareDatetime:
        return value.astimezone(UTC)


class CloudLayer(BaseModel):
    cover: str | None = None
    base_ft_agl: float | None = None


class HazardLayer(BaseModel):
    type: str | None = None
    intensity: str | None = None
    base_ft_msl: float | None = None
    top_ft_msl: float | None = None
    frequency: str | None = None


class Metar(Observation):
    airport_id: str = Field(min_length=1)
    temperature_c: float | None
    wind_speed_kt: float | None = Field(ge=0)
    wind_gust_kt: float | None = Field(ge=0)
    visibility_m: float | None = Field(ge=0)
    visibility_is_lower_bound: bool = False
    dewpoint_c: float | None = None
    wind_dir_degrees: float | None = Field(default=None, ge=0, le=360)
    wind_variable: bool = False
    altimeter_hpa: float | None = Field(default=None, gt=0)
    cloud_layers: list[CloudLayer] = Field(default_factory=list)
    wx_string: str | None = None
    flight_category: Literal["VFR", "MVFR", "IFR", "LIFR"] | None = None


class Pirep(Observation):
    airport_id: str | None = Field(min_length=1)
    remarks: str | None = Field(min_length=1)
    aircraft_ref: str | None = None
    altitude_ft_msl: float | None = None
    turbulence: list[HazardLayer] = Field(default_factory=list)
    icing: list[HazardLayer] = Field(default_factory=list)


INPUTS = {"metar.raw": (Metar, "airport_id"), "pirep.raw": (Pirep, "event_id")}


class ProcessorOutput(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, str_strip_whitespace=True)

    airport_id: str = Field(min_length=1)
    processed_at: AwareDatetime

    @field_validator("processed_at", "event_time", "window_start", "window_end", check_fields=False)
    @classmethod
    def utc(cls, value: AwareDatetime) -> AwareDatetime:
        return value.astimezone(UTC)


class MetarStats(ProcessorOutput):
    window_start: AwareDatetime
    window_end: AwareDatetime
    observation_count: int = Field(gt=0)
    avg_temperature_c: float | None
    max_wind_speed_kt: float | None = Field(ge=0)
    min_visibility_m: float | None = Field(ge=0)
    min_visibility_is_lower_bound: bool
    avg_dewpoint_c: float | None = None
    max_wind_gust_kt: float | None = Field(default=None, ge=0)
    avg_altimeter_hpa: float | None = Field(default=None, gt=0)
    is_final: bool

    @model_validator(mode="after")
    def check_window(self):
        start = self.window_start
        if (
            start.minute
            or start.second
            or start.microsecond
            or self.window_end != start + timedelta(hours=1)
        ):
            raise ValueError("Expected an aligned UTC hour")
        if self.min_visibility_m is None and self.min_visibility_is_lower_bound:
            raise ValueError("Missing visibility cannot be a lower bound")
        return self


class MetarAlert(ProcessorOutput):
    event_id: str = Field(min_length=1)
    event_time: AwareDatetime
    rule: Literal[
        "low_visibility",
        "strong_wind",
        "wind_gust",
        "low_ceiling",
        "thunderstorm",
        "freezing_rain",
        "heavy_precipitation",
        "fog",
    ]
    value: float | None
    threshold: float | None
    unit: str | None
    wx_code: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def check_measurement(self):
        units = {
            "low_visibility": "m",
            "strong_wind": "kt",
            "wind_gust": "kt",
            "low_ceiling": "ft_agl",
        }
        if self.rule in units:
            if (
                self.unit != units[self.rule]
                or self.value is None
                or self.threshold is None
                or self.wx_code is not None
            ):
                raise ValueError("Expected numeric alert with matching units")
        elif not self.wx_code or any(
            v is not None for v in (self.value, self.threshold, self.unit)
        ):
            raise ValueError("Expected a weather code without numeric measurements")
        return self


class EnrichedPirep(Pirep):
    status: Literal["ok", "skipped", "error"]
    processed_at: AwareDatetime
    model_version: str | None
    hazards: list[
        Literal["turbulence", "icing", "wind_shear", "precipitation", "low_visibility", "other"]
    ] = Field(default_factory=list)
    severity: Literal["light", "moderate", "severe", "extreme", "unknown"] = "unknown"
    flight_phase: Literal[
        "climb", "cruise", "descent", "approach", "landing", "takeoff", "unknown"
    ] = "unknown"

    @model_validator(mode="after")
    def check_result(self):
        if len(set(self.hazards)) != len(self.hazards):
            raise ValueError("Duplicate hazards")
        if self.status != "ok" and (
            self.hazards or self.severity != "unknown" or self.flight_phase != "unknown"
        ):
            raise ValueError("Unexpected predictions without successful analysis")
        return self
