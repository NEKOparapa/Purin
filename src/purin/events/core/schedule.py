"""共享日程与主会话的到点通知。"""

import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, Field, StringConstraints, field_validator

from purin.events.core.presentation import timestamp_text
from purin.events.core.support import Daily, LocalTime, daily_slots
from purin.events.core.types import EventInput, Identifier, _Record

type ScheduleAction = Literal["notify_agent", "notify_device"]
type ScheduleStatus = Literal["scheduled", "triggered", "paused"]
type AgentRole = Literal["main", "support"]


def next_slot(
    daily_time: str, weekdays: list[int] | None, now: datetime, zone: ZoneInfo
) -> datetime:
    pattern = Daily(kind="daily", local_time=daily_time, weekdays=weekdays or list(range(1, 8)))
    slots = daily_slots(pattern, now, now + timedelta(days=15), zone)
    if not slots:
        raise ValueError("找不到可用的下次执行时间")
    return slots[0]


class ScheduleEntry(_Record):
    id: Identifier
    title: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)]
    content: Annotated[str, Field(max_length=16000)] = ""
    trigger_at: AwareDatetime
    action: ScheduleAction = "notify_agent"
    status: ScheduleStatus = "scheduled"
    triggered_at: AwareDatetime | None = None

    created_by: AgentRole = "main"
    recipient: AgentRole | None = "main"
    daily_time: LocalTime | None = None
    weekdays: list[int] | None = None
    until_at: AwareDatetime | None = None
    revision: int = 1
    paused_by: str | None = None
    last_result: str | None = None

    @field_validator("weekdays", mode="before")
    @classmethod
    def decode_days(cls, value: object) -> object:
        return json.loads(value) if isinstance(value, str) else value

    @field_validator("trigger_at", "triggered_at", "until_at")
    @classmethod
    def normalize_time(cls, value: datetime | None) -> datetime | None:
        return value.astimezone(UTC) if value is not None else None


def due_notification(entry: ScheduleEntry, user_id: str, conversation_id: str) -> EventInput:
    device_id = "purin:internal:schedule:" + sha256(user_id.encode()).hexdigest()
    return EventInput(
        device_id=device_id,
        conversation_id=conversation_id,
        layer="notification",
        type="schedule.due",
        source_id="支援 Agent" if entry.created_by == "support" else "时间表",
        wake_policy="when_idle" if entry.created_by == "support" else None,
        producer_event_id=(
            f"{entry.id}/{entry.trigger_at.isoformat()}" if entry.daily_time else entry.id
        ),
        correlation_id=entry.id,
        occurred_at=entry.trigger_at,
        payload={
            "title": entry.title,
            "content": entry.content,
            "trigger_at": timestamp_text(entry.trigger_at),
        },
    )
