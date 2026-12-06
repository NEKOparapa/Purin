"""Navigate recorded perception inputs and the immutable session messages that accepted them."""

import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal, NotRequired, TypedDict

from purin.agent import UserMessage
from purin.events.core.perception_tokens import count_tokens
from purin.events.core.presentation import timestamp_text
from purin.events.core.timeline_compression import TimelinePolicy
from purin.events.storage.read_snapshot import read_snapshot


class TimelineUsage(TypedDict):
    tokens: int
    tokenizer: Literal["deepseek-v4"]
    budget: NotRequired[int]
    devices: list[str]
    duration_seconds: float | None


@dataclass
class Projection:
    threshold: int | None = None
    deduct_short: bool = False
    tokens: int = 0


def projections(
    db: sqlite3.Connection, user: str, conversation: str, ids: list[str]
) -> dict[str, Projection]:
    result: dict[str, Projection] = {}
    for event, threshold, deduct_short, tokens in db.execute(
        "SELECT json_extract(i.data,'$.source_event_ids[0]'),m.dwell_threshold,m.deduct_short,"
        "m.perception_tokens "
        "FROM json_each(?) ids CROSS JOIN activity_items i ON i.activity_id=ids.value "
        "CROSS JOIN activity_deliveries d ON d.activity_seq=i.seq AND d.conversation_id=? "
        "JOIN activity_projections m ON m.activity_seq=i.seq "
        "WHERE i.user_id=? AND m.perception_line IS NOT NULL",
        (json.dumps(ids + [id_ + ":visual" for id_ in ids]), conversation, user),
    ):
        part = result.setdefault(event, Projection())
        part.threshold = threshold
        part.deduct_short = bool(deduct_short)
        part.tokens += tokens
    return result


def visit_usage(tokens: int, device_id: str, seconds: object) -> TimelineUsage:
    return TimelineUsage(
        tokens=tokens,
        tokenizer="deepseek-v4",
        devices=[device_id],
        duration_seconds=(
            seconds
            if isinstance(seconds, (float, int)) and not isinstance(seconds, bool) and seconds >= 0
            else None
        ),
    )


class MessageRef(TypedDict):
    id: str
    written_at: str | None
    parts: list[Literal["observation", "visual"]]
    usage: NotRequired[TimelineUsage]


def message_refs(
    db: sqlite3.Connection,
    user: str,
    conversation: str,
    event_ids: list[str],
    policy: TimelinePolicy,
) -> dict[str, list[MessageRef]]:
    """An applied but filtered row shares the receipt, not the message."""
    by_event: dict[str, dict[str, MessageRef]] = {}
    usage: dict[str, TimelineUsage | None] = {}
    ids = event_ids + [event + ":visual" for event in event_ids]
    rows = db.execute(
        "SELECT json_extract(i.data,'$.source_event_ids[0]'),i.activity_id,h.seq,"
        "d.input_index,t.written_at FROM json_each(?) ids "
        "CROSS JOIN activity_items i ON i.activity_id=ids.value "
        "CROSS JOIN activity_deliveries d ON d.activity_seq=i.seq AND d.conversation_id=? "
        "JOIN activity_projections m ON m.activity_seq=i.seq AND m.perception_line!='' "
        "JOIN session_history h ON h.conversation_id=d.conversation_id AND "
        "h.run_id=d.input_run_id AND d.input_index IS NOT NULL "
        "JOIN timeline_input_times t ON t.run_id=h.run_id AND t.input_index=d.input_index "
        "WHERE i.user_id=? ORDER BY 3,4,i.seq",
        (json.dumps(ids), conversation, user),
    )
    for event, activity, seq, index, written in rows:
        key = f"history-{seq}-{index}"
        ref = by_event.setdefault(event, {}).setdefault(
            key,
            {"id": key, "written_at": written, "parts": []},
        )
        ref["parts"].append("observation" if activity == event else "visual")
        if key not in usage:
            try:
                original, _, run_id = _slot(db, seq, index, user, conversation)
            except LookupError:
                usage[key] = None
            else:
                devices, seconds = _source_totals(db, conversation, user, run_id, index)
                usage[key] = TimelineUsage(
                    tokens=count_tokens(original),
                    tokenizer="deepseek-v4",
                    budget=policy.delivery_tokens,
                    devices=devices,
                    duration_seconds=seconds,
                )
        if (info := usage[key]) is not None:
            ref["usage"] = info
    return {event: list(refs.values()) for event, refs in by_event.items()}


def _source_totals(
    db: sqlite3.Connection, conversation: str, user: str, run_id: str, index: int
) -> tuple[list[str], float | None]:
    duration = "json_extract(i.data,'$.content.value.duration_seconds')"
    rows = db.execute(
        "SELECT json_extract(i.data,'$.device_id') AS device, SUM(CASE WHEN "
        "json_type(i.data,'$.content.value.duration_seconds') IN ('integer','real') "
        f"AND {duration}>=0 THEN {duration} END) "
        "FROM activity_deliveries d JOIN activity_items i ON i.seq=d.activity_seq "
        "JOIN activity_projections m ON m.activity_seq=d.activity_seq "
        "WHERE d.conversation_id=? AND i.user_id=? AND m.perception_line IS NOT '' "
        "AND d.input_run_id=? AND d.input_index=? "
        "GROUP BY device ORDER BY device",
        (conversation, user, run_id, index),
    ).fetchall()
    durations = [row[1] for row in rows if row[1] is not None]
    return [row[0] for row in rows], sum(durations) if durations else None


def _slot(
    db: sqlite3.Connection, seq: int, index: int, user: str, conversation: str
) -> tuple[str, str | None, str]:
    row = db.execute(
        "SELECT h.run_id,json_extract(j.messages,?),t.written_at "
        "FROM session_history h JOIN dispatch_jobs j ON j.job_id=h.run_id AND j.user_id=? "
        "JOIN timeline_input_times t ON t.run_id=h.run_id AND t.input_index=? "
        "WHERE h.seq=? AND h.conversation_id=?",
        (f"$[{index}]", user, index, seq, conversation),
    ).fetchone()
    if row and row[1]:
        saved = json.loads(row[1])
        if saved.get("role") == "user" and saved.get("source") == "timeline":
            msg = UserMessage(saved["text"], "timeline", saved["timestamp"], saved["origin"])
            return msg.model_text(), row[2], row[0]
    raise LookupError("Unknown timeline message")


def members(
    db: sqlite3.Connection,
    user: str,
    conversation: str,
    target: str,
    cursor: str | None,
    limit: int,
    policy: TimelinePolicy,
) -> dict[str, Any]:
    match = re.fullmatch(r"history-([1-9][0-9]{0,18})-([0-9]{1,10})", target)
    if not match or not 1 <= limit <= 100:
        raise ValueError("Invalid trace target or limit")
    after = 0
    if cursor is not None:
        prefix = target + ":"
        if not cursor.startswith(prefix) or not re.fullmatch(
            r"[1-9][0-9]{0,18}", cursor[len(prefix) :]
        ):
            raise ValueError("Invalid trace cursor")
        after = int(cursor[len(prefix) :])
    seq, index = int(match[1]), int(match[2])
    if max(after, seq) > 2**63 - 1:
        raise ValueError("Invalid trace position")
    with read_snapshot(db):
        text, written, run_id = _slot(db, seq, index, user, conversation)
        rows = db.execute(
            "SELECT i.seq,i.activity_id,m.is_slice,json_extract(i.data,'$.source_event_ids[0]'),"
            "i.occurred_at,json_extract(i.data,'$.device_id'),"
            "COALESCE(json_extract(i.data,'$.content.value.foreground_app'),"
            "json_extract(i.data,'$.content.state_key'),json_extract(i.data,'$.event_type')), "
            "json_extract(i.data,'$.content.value.started_at'),"
            "CASE WHEN json_type(e.data,'$.payload.value.duration_seconds') IN ('integer','real') "
            "THEN json_extract(e.data,'$.payload.value.duration_seconds') END "
            "FROM activity_deliveries d JOIN activity_items i ON i.seq=d.activity_seq "
            "JOIN activity_projections m ON m.activity_seq=i.seq "
            "LEFT JOIN perception_events e ON m.is_slice=0 AND "
            "e.event_id=json_extract(i.data,'$.source_event_ids[0]') "
            "WHERE d.conversation_id=? AND i.user_id=? AND m.perception_line IS NOT '' AND "
            "d.input_run_id=? AND d.input_index=? AND d.activity_seq>? "
            "ORDER BY d.activity_seq LIMIT ?",
            (conversation, user, run_id, index, after, limit + 1),
        ).fetchall()
        costs = projections(db, user, conversation, list({r[3] for r in rows[:limit] if not r[2]}))
        return {
            "text": text,
            "written_at": written,
            "items": [
                {
                    "id": activity,
                    "event_id": None if is_slice else event,
                    "title": "切片"
                    if is_slice
                    else "截图识别补充"
                    if title == "desktop.visual"
                    else title,
                    "device_id": device_id,
                    **(
                        {
                            "usage": {
                                **visit_usage(costs[event].tokens, device_id, seconds),
                                "budget": policy.delivery_tokens,
                            }
                        }
                        if event in costs
                        else {}
                    ),
                    "occurred_at": start
                    if isinstance(start, str)
                    else timestamp_text(datetime.fromtimestamp(at, UTC)),
                }
                for _, activity, is_slice, event, at, device_id, title, start, seconds in rows[
                    :limit
                ]
            ],
            "next_cursor": f"{target}:{rows[limit - 1][0]}" if len(rows) > limit else None,
        }
