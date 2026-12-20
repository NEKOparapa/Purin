"""Read-only history for the current account, with occurrence times from each source."""

import asyncio
import json
import sqlite3
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Literal, get_args

from purin.events.core.activity import ActivityItem
from purin.events.core.types import EventRecord, event_message
from purin.events.storage.audit import redact_audit_value
from purin.events.storage.repositories.perception_agent import IndexedActivity
from purin.memory.security import redact

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore

type Layer = Literal["conversation", "perception", "notification", "record"]
LAYERS: tuple[Layer, ...] = get_args(Layer.__value__)


@dataclass(frozen=True, slots=True)
class Entry:
    ref: str
    at: float
    kind: str
    text: str
    role: str = ""
    thread: str = ""
    activity: IndexedActivity | None = None


_DIALOGUE = """
SELECT d.seq, d.conversation_id, d.event_id, d.output_id,
       coalesce(d.completed_at,json_extract(e.data,'$.occurred_at')) AS at,
       coalesce(json_extract(e.data,'$.payload.text'),o.text) AS body
FROM dialogue_entries d
LEFT JOIN conversation_events e ON e.event_id=d.event_id
LEFT JOIN outputs o ON o.output_id=d.output_id
WHERE d.user_id=:user
  AND (d.event_id IS NOT NULL OR o.status NOT IN ('cancelled','failed'))
  AND (:ref IS NULL OR 'event:'||d.event_id=:ref OR 'output:'||d.output_id=:ref)
  AND julianday(at) >= julianday(:start,'unixepoch')
  AND julianday(at) <= julianday(:end,'unixepoch')
ORDER BY julianday(at) DESC,d.seq DESC
"""
_NOTIFICATIONS = """
SELECT * FROM (
    SELECT 'event:'||event_id AS ref, data, json_extract(data,'$.occurred_at') AS at,
           seq,NULL AS title,NULL AS body
    FROM notification_events WHERE user_id=:user
    UNION ALL
    SELECT 'notice:'||id,NULL,created_at,seq,title,body FROM user_notifications
    WHERE user_id=:user
)
WHERE (:ref IS NULL OR ref=:ref)
  AND julianday(at) >= julianday(:start,'unixepoch')
  AND julianday(at) <= julianday(:end,'unixepoch')
ORDER BY julianday(at) DESC,seq DESC,ref
"""
_RECORDS = """
SELECT i.item_id, i.record_type, i.title, i.occurred_at, i.payload_json, i.payload_path
FROM record_items i
WHERE i.user_id=:user AND i.status!='filtered'
  AND (:ref IS NULL OR 'record:'||i.item_id=:ref)
  AND julianday(i.occurred_at) >= julianday(:start,'unixepoch')
  AND julianday(i.occurred_at) <= julianday(:end,'unixepoch')
ORDER BY i.occurred_at DESC,i.item_id DESC
"""
_ACTIVITIES = """
SELECT i.seq,i.data,p.dwell_threshold,p.deduct_short,p.perception_line
FROM activity_items i
JOIN activity_projections p ON p.activity_seq=i.seq
JOIN perception_events e ON e.event_id=json_extract(i.data,'$.source_event_ids[0]')
 AND e.user_id=i.user_id AND e.filter_reason IS NULL
WHERE i.user_id=:user AND i.canonical_change=1 AND trim(p.perception_line)!=''
  AND (:ref IS NULL OR 'activity:'||i.seq=:ref)
  AND i.occurred_at BETWEEN :start AND :end
ORDER BY i.occurred_at DESC,i.seq DESC
"""
_SOURCES = {
    "conversation": _DIALOGUE,
    "notification": _NOTIFICATIONS,
    "record": _RECORDS,
    "perception": _ACTIVITIES,
}


def _record_text(store: "SQLiteStore", row: sqlite3.Row) -> str:
    value = store.records.read_payload(row["payload_json"], row["payload_path"])
    body = (
        value
        if isinstance(value, str)
        else json.dumps(redact_audit_value(value), ensure_ascii=False, indent=2)
    )
    return redact("\n".join(filter(None, (row["title"], body))))


async def entries(
    store: "SQLiteStore",
    user: str,
    layer: Layer,
    start: float,
    end: float,
    ref: str | None,
    project: Callable[[IndexedActivity], str] | None = None,
) -> AsyncGenerator[Entry]:
    store._ensure_open()
    params = dict(user=user, start=start, end=end, ref=ref)
    rows = store._connection.execute(_SOURCES[layer], params)
    try:
        for n, row in enumerate(rows):
            if n and n % 64 == 0:
                await asyncio.sleep(0)
            if layer == "conversation":
                user_turn = row["event_id"] is not None
                key = "event:" + row["event_id"] if user_turn else "output:" + row["output_id"]
                yield Entry(
                    key,
                    datetime.fromisoformat(row["at"]).timestamp(),
                    "user.message" if user_turn else "assistant.reply",
                    redact(row["body"] or ""),
                    "user" if user_turn else "assistant",
                    thread=row["conversation_id"],
                )
            elif layer == "notification":
                if row["data"] is None:
                    yield Entry(
                        row["ref"],
                        datetime.fromisoformat(row["at"]).timestamp(),
                        "device.notification",
                        redact(row["title"] + "\n" + row["body"]),
                    )
                    continue
                event = EventRecord.model_validate_json(row["data"])
                event = event.model_copy(update={"payload": redact_audit_value(event.payload)})
                yield Entry(
                    "event:" + event.event_id,
                    event.occurred_at.timestamp(),
                    event.type,
                    redact(event_message(event).text),
                )
            elif layer == "record":
                text = await asyncio.to_thread(_record_text, store, row)
                yield Entry(
                    "record:" + row["item_id"],
                    datetime.fromisoformat(row["occurred_at"]).timestamp(),
                    row["record_type"],
                    text,
                )
            else:
                item = ActivityItem.model_validate_json(row["data"])
                activity = IndexedActivity(
                    row["seq"],
                    item,
                    row["perception_line"],
                    row["dwell_threshold"],
                    bool(row["deduct_short"]),
                )
                line = project(activity) if project else activity.line
                kind = item.content.get("state_key") if isinstance(item.content, dict) else None
                if line:
                    yield Entry(
                        f"activity:{row['seq']}",
                        item.occurred_at.timestamp(),
                        str(kind or item.event_type),
                        redact(line),
                        activity=activity,
                    )
    finally:
        rows.close()
