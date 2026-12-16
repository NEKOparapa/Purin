"""Bounded rules shared by live matching and historical preview."""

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
    "schedule.due": {"schedule_id": str},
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


class Selector(Strict):
    signal: ShortText
    where: dict[ShortText, ShortText | int | bool] = Field(max_length=4)

    @model_validator(mode="after")
    def check_fields(self) -> Self:
        if self.signal not in CATALOG:
            raise ValueError("unsupported_signal")
        for key, value in self.where.items():
            if type(value) is not CATALOG[self.signal].get(key):
                raise ValueError(f"invalid_filter: {key}")
            if key == "format" and value not in ("agent", "txt"):
                raise ValueError("invalid_format")
            if key == "kind" and value not in ("arrival", "departure"):
                raise ValueError("invalid_location_transition")
        return self


class Event(Selector):
    kind: Literal["event"]


DEFAULT_PATROL_TIMES: tuple[str, ...] = ("06:00",)
DEFAULT_PATROL_WEEKDAYS: tuple[int, ...] = (1, 2, 3, 4, 5, 6, 7)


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


class PatrolSchedule(Strict):
    times: list[LocalTime] = Field(
        default_factory=lambda: list(DEFAULT_PATROL_TIMES), min_length=1, max_length=3
    )
    weekdays: list[Annotated[int, Field(ge=1, le=7)]] = Field(
        default_factory=lambda: list(DEFAULT_PATROL_WEEKDAYS), min_length=1, max_length=7
    )

    @field_validator("times")
    @classmethod
    def unique_times(cls, value: list[str]) -> list[str]:
        if len(set(value)) != len(value):
            raise ValueError("duplicate_time")
        return sorted(value)

    @field_validator("weekdays")
    @classmethod
    def unique_weekdays(cls, value: list[int]) -> list[int]:
        if len(set(value)) != len(value):
            raise ValueError("duplicate_weekday")
        return sorted(value)


class Once(Strict):
    kind: Literal["at"]
    at: Timestamp


class Count(Selector):
    kind: Literal["count"]
    window_s: int = Field(ge=60, le=604800)
    op: Literal["eq", "gte"]
    n: int = Field(ge=0, le=100)

    @model_validator(mode="after")
    def check_threshold(self) -> Self:
        if self.op == "gte" and not self.n:
            raise ValueError("always_true_count")
        return self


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
    focus_id: ShortText
    question: Annotated[str, Field(min_length=1, max_length=240)]
    on: Event | Daily | Once = Field(discriminator="kind")
    guards: list[Annotated[Count | LocalWindow, Field(discriminator="kind")]] = Field(max_length=4)
    cooldown_s: int = Field(ge=900, le=604800)
    grace_s: int = Field(ge=60, le=21600)
    expires_at: Timestamp

    @model_validator(mode="after")
    def check_due(self) -> Self:
        if isinstance(self.on, Once) and self.on.at >= self.expires_at:
            raise ValueError("due_after_expiry")
        return self


class Signal(Strict):
    signal: str
    fields: dict[str, str | int | bool]
    occurred_at: AwareDatetime
    known_at: AwareDatetime


def matches(selector: Selector, item: Signal) -> bool | None:
    """None indicates a potentially relevant observation missing a requested field."""
    if selector.signal != item.signal:
        return False
    missing = False
    for key, expected in selector.where.items():
        actual = item.fields.get(key)
        if type(actual) is not type(expected):
            missing = True
        elif actual != expected:
            return False
    return None if missing else True


def evaluate(
    rule: Rule,
    now: datetime,
    *,
    event: Signal | None = None,
    slot: datetime | None = None,
    zone: ZoneInfo,
    history: tuple[Signal, ...] = (),
    coverage_from: datetime | None = None,
    last_hit: datetime | None = None,
) -> str:
    """Test a supplied event or timer slot. History is already scoped, deduplicated and ordered."""
    if now >= rule.expires_at:
        return "expired"
    on = rule.on
    if isinstance(on, Event):
        if event is None or slot is not None:
            return "wrong_source"
        match = matches(on, event)
        if match is not True:
            return "unknown" if match is None else "different_event"
        anchor, due = event.known_at, event.occurred_at
        history = (*history, event)
    else:
        if slot is None or event is not None:
            return "wrong_source"
        anchor = due = slot
        local = slot.astimezone(zone)
        if isinstance(on, Once):
            if slot != on.at:
                return "wrong_slot"
        elif (
            local.isoweekday() not in on.weekdays
            or local.strftime("%H:%M") != on.local_time
            or local.second
            or local.microsecond
            or local.fold
        ):
            return "wrong_slot"
    if now < anchor or due > anchor:
        return "future"
    if now >= due + timedelta(seconds=rule.grace_s):
        return "stale"
    if last_hit is not None and now < last_hit + timedelta(seconds=rule.cooldown_s):
        return "cooldown"
    for guard in rule.guards:
        if isinstance(guard, LocalWindow):
            t = anchor.astimezone(zone).strftime("%H:%M")
            start, end = guard.start, guard.end
            inside = start <= t < end if start < end else t >= start or t < end
            if not inside:
                return "outside_window"
            continue
        start_at = anchor - timedelta(seconds=guard.window_s)
        if coverage_from is None or coverage_from > start_at:
            return "unknown"
        results = [
            matches(guard, item)
            for item in history
            if start_at < item.occurred_at <= anchor and item.known_at <= anchor
        ]
        if None in results:
            return "unknown"
        count = results.count(True)
        if not (count == guard.n if guard.op == "eq" else count >= guard.n):
            return "count_mismatch"
    return "candidate"


def sources(rule: Rule) -> set[str]:
    return {part.signal for part in (rule.on, *rule.guards) if isinstance(part, Selector)}


def fingerprint(rule: Rule) -> str:
    data = rule.model_dump(mode="json", include={"focus_id", "on", "guards"})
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
    if isinstance(on, Event):
        return None
    slots = (
        [on.at] if isinstance(on, Once) else daily_slots(on, now, now + timedelta(days=15), zone)
    )
    return next((t.timestamp() for t in slots if now < t < rule.expires_at), None)


def enabled_catalog(perception: bool, location: bool) -> dict[str, dict[str, str]]:
    return {
        name: {k: v.__name__ for k, v in fields.items()}
        for name, fields in CATALOG.items()
        if name in ("conversation.settled", "schedule.due")
        or perception
        and (name != "mobile.location" or location)
    }
