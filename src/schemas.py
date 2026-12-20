"""Kafka input contracts shared with the streaming processor."""

from datetime import UTC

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


class Metar(Observation):
    airport_id: str = Field(min_length=1)
    temperature_c: float | None
    wind_speed_kt: float | None = Field(ge=0)
    wind_gust_kt: float | None = Field(ge=0)
    visibility_m: float | None = Field(ge=0)
    visibility_is_lower_bound: bool = False


class Pirep(Observation):
    airport_id: str | None = Field(min_length=1)
    remarks: str | None = Field(min_length=1)


INPUTS = {"metar.raw": (Metar, "airport_id"), "pirep.raw": (Pirep, "event_id")}
