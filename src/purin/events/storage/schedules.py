"""Indexed, conversation-scoped queries for the persistent agent calendar."""

import re
import sqlite3
from datetime import UTC, datetime

from purin.events.core.schedule import AgentRole, ScheduleAction, ScheduleEntry, ScheduleStatus

EXTRA = "created_by,recipient,daily_time,weekdays,until_at,revision,paused_by,last_result"
FIELDS = (
    f"id,title,content,action,trigger_at,triggered_at,{EXTRA},"
    "CASE WHEN triggered_at IS NOT NULL THEN 'triggered' WHEN paused_by IS NOT NULL "
    "THEN 'paused' ELSE 'scheduled' END AS status"
)

# Both the client calendar and the admin view show each card exactly once.
CALENDAR_SOURCE = (
    f"(SELECT id,user_id,conversation_id,title,content,action,trigger_at,triggered_at,{EXTRA} "
    "FROM schedules UNION ALL SELECT n.id,n.user_id,n.conversation_id,"
    "n.title,n.body,'notify_device',coalesce(n.notify_at,n.created_at),n.created_at,"
    "'main',NULL,NULL,NULL,NULL,1,NULL,NULL "
    "FROM user_notifications n LEFT JOIN scheduled_notifications p ON p.id=n.id "
    "WHERE p.schedule_id IS NULL)"
)


def stamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Schedule times must include a time zone")
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def list_entries(
    db: sqlite3.Connection,
    user_id: str,
    conversation_id: str,
    start: datetime | None,
    end: datetime | None,
    status: ScheduleStatus | None,
    limit: int,
    cursor: str | None,
    inbox_device: str | None = None,
    action: ScheduleAction | None = None,
    recipient: AgentRole | None = None,
) -> tuple[list[ScheduleEntry], str | None]:
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("Schedule page size must be between 1 and 100")
    if start is not None and end is not None and stamp(start) >= stamp(end):
        raise ValueError("Schedule start must be earlier than end")
    conditions = ["user_id=?", "conversation_id=?"]
    params: list[str | int] = [user_id, conversation_id]
    if inbox_device is not None:
        # Device calendars only represent pending and completed dates.
        conditions.append("paused_by IS NULL AND coalesce(last_result,'')!='retired'")
    if action is not None:
        conditions.append("action=?")
        params.append(action)
    if recipient is not None:
        conditions.append("recipient=?")
        params.append(recipient)
    if start is not None:
        conditions.append("trigger_at>=?")
        params.append(stamp(start))
    if end is not None:
        conditions.append("trigger_at<?")
        params.append(stamp(end))
    if status is not None:
        statuses = {
            "scheduled": "triggered_at IS NULL AND paused_by IS NULL",
            "paused": "triggered_at IS NULL AND paused_by IS NOT NULL",
            "triggered": "triggered_at IS NOT NULL",
        }
        if status not in statuses:
            raise ValueError("Unknown schedule status")
        conditions.append(statuses[status])
    if cursor is not None:
        when, _, entry_id = cursor.partition("|")
        if (
            not re.fullmatch(
                r"(?:sch|ntf)_[0-9a-f]{32}" if inbox_device else r"sch_[0-9a-f]{32}", entry_id
            )
            or stamp(datetime.fromisoformat(when)) != when
        ):
            raise ValueError("Invalid schedule cursor")
        conditions.append("(trigger_at,id)>(?,?)")
        params.extend((when, entry_id))
    source = CALENDAR_SOURCE if inbox_device is not None else "schedules"
    rows = db.execute(
        f"SELECT {FIELDS} FROM {source} WHERE "
        + " AND ".join(conditions)
        + " ORDER BY trigger_at,id LIMIT ?",
        (*params, limit + 1),
    ).fetchall()
    items = [ScheduleEntry.model_validate(dict(r)) for r in rows[:limit]]
    next_cursor = (
        f"{rows[limit - 1]['trigger_at']}|{rows[limit - 1]['id']}" if len(rows) > limit else None
    )
    return items, next_cursor
