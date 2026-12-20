"""Kafka input contracts shared with the streaming processor."""

from datetime import UTC
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator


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
