"""Support timers and the minimal fields retained for discovery."""

import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import Annotated, Literal, Self
from zoneinfo import ZoneInfo

from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

CATALOG: dict[str, dict[str, type]] = {
    "reader.progress": {"book_id": str, "format": str, "at_end": bool, "chapter": int},
    "conversation.settled": {},
    "desktop.window_span": {"foreground_app": str},
    "mobile.app_usage": {"foreground_app": str},
    "mobile.location": {"kind": str},
    "camera.presence_span": {"scene": str, "ambient_audio": str},
}


def _timestamp(value: object) -> object:
    return datetime.fromisoformat(value) if isinstance(value, str) else value


type Timestamp = Annotated[AwareDatetime, BeforeValidator(_timestamp)]
type LocalTime = Annotated[str, Field(pattern=r"^(?:[01][0-9]|2[0-3]):[0-5][0-9]$")]
type ShortText = Annotated[str, Field(min_length=1, max_length=128)]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)


class Daily(Strict):
    kind: Literal["daily"]
    local_time: LocalTime
    weekdays: list[Annotated[int, Field(ge=1, le=7)]] = Field(min_length=1, max_length=7)

    @field_validator("weekdays")
    @classmethod
    def unique_days(cls, value: list[int]) -> list[int]:
        if len(set(value)) != len(value):
            raise ValueError("duplicate_weekday")
        return value


class Once(Strict):
    kind: Literal["at"]
    at: Timestamp


class LocalWindow(Strict):
    kind: Literal["local_window"]
    start: LocalTime
    end: LocalTime

    @model_validator(mode="after")
    def check_window(self) -> Self:
        if self.start == self.end:
            raise ValueError("empty_window")
        return self


class Rule(Strict):
    schema_version: Literal[1]
    question: Annotated[str, Field(min_length=1, max_length=240)]
    on: Daily | Once = Field(discriminator="kind")
    # Older time-only timers may narrow the local hour. Never ignore a saved condition.
    guards: list[LocalWindow] = Field(default_factory=list, max_length=4)
    cooldown_s: int = Field(ge=900, le=604800)
    grace_s: int = Field(ge=60, le=21600)
    expires_at: Timestamp

    @model_validator(mode="after")
    def check_due(self) -> Self:
        if isinstance(self.on, Once) and self.on.at >= self.expires_at:
            raise ValueError("due_after_expiry")
        return self


def evaluate(
    rule: Rule,
    now: datetime,
    *,
    slot: datetime,
    zone: ZoneInfo,
    last_hit: datetime | None = None,
) -> str:
    if now >= rule.expires_at:
        return "expired"
    on = rule.on
    local = slot.astimezone(zone)
    clock = local.strftime("%H:%M")
    if isinstance(on, Once):
        if slot != on.at:
            return "wrong_slot"
    elif (
        local.isoweekday() not in on.weekdays
        or clock != on.local_time
        or local.second
        or local.microsecond
        or local.fold
    ):
        return "wrong_slot"
    if now < slot:
        return "future"
    if now >= slot + timedelta(seconds=rule.grace_s):
        return "stale"
    if last_hit is not None and now < last_hit + timedelta(seconds=rule.cooldown_s):
        return "cooldown"
    for guard in rule.guards:
        start, end = guard.start, guard.end
        inside = start <= clock < end if start < end else clock >= start or clock < end
        if not inside:
            return "outside_window"
    return "candidate"


def fingerprint(rule: Rule) -> str:
    data = rule.model_dump(mode="json", include={"on", "guards"})
    data["question"] = rule.question.strip().casefold()
    if isinstance(rule.on, Daily):
        data["on"]["weekdays"].sort()
    if isinstance(rule.on, Once):
        data["on"]["at"] = rule.on.at.astimezone(UTC).isoformat()
    data["guards"].sort(key=lambda g: json.dumps(g, sort_keys=True))
    return sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


def daily_slots(on: Daily, start: datetime, end: datetime, zone: ZoneInfo) -> list[datetime]:
    """Slots in (start, end], omitting DST gaps and the repeated local minute."""
    day = start.astimezone(zone).date()
    last = end.astimezone(zone).date()
    result = []
    while day <= last:
        if day.isoweekday() in on.weekdays:
            wall = datetime.fromisoformat(f"{day}T{on.local_time}")
            at = wall.replace(tzinfo=zone, fold=0).astimezone(UTC)
            if start < at <= end and at.astimezone(zone).replace(tzinfo=None) == wall:
                result.append(at)
        day += timedelta(days=1)
    return result


def next_due(rule: Rule, now: datetime, zone: ZoneInfo) -> float | None:
    on = rule.on
    slots = (
        [on.at] if isinstance(on, Once) else daily_slots(on, now, now + timedelta(days=15), zone)
    )
    return next((t.timestamp() for t in slots if now < t < rule.expires_at), None)


def enabled_catalog(perception: bool, location: bool) -> dict[str, dict[str, str]]:
    return {
        name: {k: v.__name__ for k, v in fields.items()}
        for name, fields in CATALOG.items()
        if name == "conversation.settled" or perception and (name != "mobile.location" or location)
    }
