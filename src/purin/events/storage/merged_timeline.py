"""Chronological conversation activity and the perception runs that read it."""

import sqlite3
from collections.abc import Iterator
from datetime import UTC, datetime

from purin.events.core.activity import ActivityItem
from purin.events.core.presentation import timestamp_text


def entry_text(item: ActivityItem, line: str) -> str:
    instant = timestamp_text(item.occurred_at)
    if not line or line.startswith(instant):
        return line
    layer = "感知" if item.kind == "perception" else "切片"
    return f"{instant} | {layer} · {item.device_id} | {line}"


def add(db: sqlite3.Connection, room: str, seq: int, item: ActivityItem, line: str) -> None:
    line = entry_text(item, line)
    if not line:
        return
    at = round(item.occurred_at.timestamp() * 1_000_000)
    key = item.activity_key if item.kind == "slice" else None
    if key is not None:
        db.execute("DELETE FROM merged_entries WHERE room=? AND slice_key=?", (room, key))
    db.execute(
        "INSERT INTO merged_entries(room,seq,at,layer,slice_key,line) VALUES(?,?,?,?,?,?)",
        (room, seq, at, item.kind, key, line),
    )


def stamp(at: int) -> str:
    return timestamp_text(datetime.fromtimestamp(at / 1_000_000, UTC))


SPAN_COLUMNS = (
    "CASE WHEN json_extract(i.data,'$.content.state_key') "
    "IN ('desktop.window_span','mobile.app_usage') THEN "
    "json_extract(i.data,'$.content.value.started_at') END started,"
    "COALESCE(json_extract(i.data,'$.ended_at'),CASE WHEN "
    "json_extract(i.data,'$.content.state_key') IN ('desktop.window_span','mobile.app_usage') THEN "
    "json_extract(i.data,'$.content.value.ended_at') END) ended"
)


def activity_span(row: sqlite3.Row) -> tuple[datetime, datetime]:
    at = datetime.fromtimestamp(row["at"] / 1_000_000, UTC)

    def endpoint(value: object) -> datetime:
        if isinstance(value, str):
            try:
                when = datetime.fromisoformat(value)
                if when.tzinfo is not None:
                    return when.astimezone(UTC)
            except (ValueError, OverflowError):
                pass
        return at

    return min(at, endpoint(row["started"])), max(at, endpoint(row["ended"]))


# started_at is UTC ISO text with either six fractional digits or no fraction.
# SQLite's date functions alone round to milliseconds, which loses timeline order.
_RUN_AT = (
    "(unixepoch(substr(r.started_at,1,19))*1000000 + CAST(substr(r.started_at,21,6) AS INTEGER))"
)


def history_rows(
    db: sqlite3.Connection, user: str, room: str, before: tuple[int, int, int], limit: int
) -> Iterator[sqlite3.Row]:
    return iter(db.execute(
        "SELECT e.at AS at,e.seq AS seq,0 part,e.layer,i.activity_id,"
        "json_extract(i.data,'$.device_id') device_id,e.line text,"
        "NULL channel,NULL status,NULL started_at,NULL finished_at,NULL error "
        "FROM merged_entries e JOIN activity_items i ON i.seq=e.seq "
        "WHERE e.room=:room AND (e.at,0,e.seq)<(:at,:part,:seq) "
        "UNION ALL "
        f"SELECT {_RUN_AT},r.id,1,NULL,NULL,NULL,NULL,"
        "r.channel,r.status,r.started_at,r.finished_at,r.error FROM agent_runs r "
        f"WHERE r.user_id=:user AND r.agent='perception' AND {_RUN_AT}<=:at "
        f"AND ({_RUN_AT},1,r.id)<(:at,:part,:seq) "
        "AND EXISTS(SELECT 1 FROM perception_run_reads rr JOIN activity_deliveries d "
        "ON d.activity_seq=rr.activity_seq AND d.conversation_id=:room WHERE rr.run_id=r.id) "
        "ORDER BY at DESC,part DESC,seq DESC LIMIT :limit",
        dict(user=user, room=room, at=before[0], seq=before[1], part=before[2], limit=limit),
    ))
