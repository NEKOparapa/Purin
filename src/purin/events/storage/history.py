"""Read-only projections of the event journals and committed agent transcripts."""

import json
import re
import sqlite3
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, NotRequired, TypedDict

from purin.events.core.activity import (
    AUDIO_RECORDING_STATE_KEY,
    activity_message,
    perception_activity,
)
from purin.events.core.mobile_location import LOCATION_STATE_KEY
from purin.events.core.perception_rules import RuleDecision, filter_perception
from purin.events.core.presentation import origin_text, timestamp_text
from purin.events.core.types import EventRecord, event_message
from purin.events.storage.perception_trace import (
    Projection,
    SalienceInfo,
    TimelineUsage,
    projections,
    salience_info,
    visit_usage,
)

type Position = tuple[int, int, int]
_MAX = 2**63 - 1
_AGENT_VIEWS = {
    "perceptionagent": ("perception", "感知 Agent"),
    "memoryagent": ("memory", "记忆 Agent"),
    "supportagent": ("support", "支援 Agent"),
}
_VIEWS = {
    *_AGENT_VIEWS,
    "conversation",
    "notification",
    "perception",
    "chat",
    "dialogue",
}
# Event times are normalized to UTC at ingestion. The same expression in the index and queries
# lets SQLite seek directly to a page boundary, including for out-of-order device captures.
_EVENT_TIME = (
    "CAST(ROUND((julianday(json_extract(data,'$.occurred_at'))-2440587.5)*86400000) AS INTEGER)"
)
_RUN_TIME = (
    "CAST(ROUND((julianday(r.started_at)-2440587.5)*86400000) AS INTEGER)"
)


class ActivityRef(TypedDict):
    via: str
    text: str
    id: str
    device_id: str
    occurred_at: str
    points: int | None


class RunTriggerInfo(TypedDict):
    bucket_score: int
    threshold: int
    is_continuation: bool


class AgentRunInfo(TypedDict):
    id: int
    channel: str
    status: str
    started_at: str
    finished_at: str | None
    error: str | None
    trigger: NotRequired[RunTriggerInfo]


class HistoryToolCall(TypedDict):
    id: str
    name: str
    arguments: dict[str, Any]


class TranscriptInfo(TypedDict, total=False):
    run_id: str
    run_triggered_at: str
    assistant_text: str
    tool_calls: list[HistoryToolCall]
    tool_call_id: str
    tool_name: str
    is_error: bool
    summary: dict[str, Any]


@dataclass(frozen=True)
class HistoryItem:
    id: str
    role: str
    source: str
    occurred_at: str | None
    text: str
    media: tuple[EventRecord, ...] = ()
    layer: str | None = None
    device_id: str | None = None
    message_id: str | None = None
    raw: EventRecord | None = None
    filter_result: str | None = None
    usage: TimelineUsage | None = None
    salience: SalienceInfo | None = None
    members: tuple[ActivityRef, ...] = ()
    run: AgentRunInfo | None = None
    transcript: TranscriptInfo = field(default_factory=TranscriptInfo)
    answer_to: str | None = None
    answer_status: str | None = None


def _dialogue(
    db: sqlite3.Connection, user: str, conversation: str, before: Position, count: int
) -> Iterator[tuple[Position, HistoryItem]]:
    rows = db.execute(
        "SELECT d.seq,e.data,o.output_id,o.text,o.layer,d.completed_at,j.status "
        "FROM dialogue_entries d "
        "LEFT JOIN dispatch_jobs j ON j.event_id=d.event_id "
        "LEFT JOIN conversation_events e ON e.event_id=d.event_id "
        "LEFT JOIN outputs o ON o.output_id=d.output_id "
        "WHERE d.user_id=? AND d.conversation_id=? AND d.seq<? ORDER BY d.seq DESC LIMIT ?",
        (user, conversation, before[0], count),
    )
    for seq, data, output_id, text, layer, completed_at, status in rows:
        if data is None:
            item = HistoryItem(output_id, "assistant", "主 Agent", completed_at, text, layer=layer)
        else:
            event = EventRecord.model_validate_json(data)
            item = replace(
                _event(event),
                layer=event.layer,
                device_id=event.device_id,
                message_id=event.producer_event_id,
                answer_to=event.correlation_id if event.source_id == "user_message" else None,
                answer_status=status if event.source_id == "user_message" else None,
            )
        yield (seq, 0, 0), item


def browse(
    db: sqlite3.Connection,
    user: str,
    conversation: str,
    view: str,
    cursor: str | None,
    limit: int,
    run_id: int | None = None,
) -> tuple[list[HistoryItem], str | None]:
    if view not in _VIEWS or not 1 <= limit <= 100:
        raise ValueError("Invalid history view or limit")
    if run_id is not None and (view not in _AGENT_VIEWS or not 1 <= run_id <= _MAX):
        raise ValueError("Invalid agent run")
    position: Position = (_MAX, _MAX, _MAX)
    if cursor is not None:
        match = re.fullmatch(r"[a-z]+:(-?[0-9]{1,19}):([0-9]{1,19}):([0-9]{1,19})", cursor)
        if not match or not cursor.startswith(view + ":"):
            raise ValueError("Invalid history cursor")
        position = (int(match[1]), int(match[2]), int(match[3]))
        if any(abs(number) > _MAX for number in position):
            raise ValueError("Invalid history cursor")
        if run_id is not None and position[0] != run_id:
            raise ValueError("Cursor belongs to another run")
    if view == "dialogue":
        records = _dialogue(db, user, conversation, position, limit + 1)
    elif view == "chat":
        records = _session(db, conversation, position)
    elif view in _AGENT_VIEWS:
        records = _agent_history(db, user, view, position, run_id)
    else:
        records = _journal(db, user, conversation, view, position, limit + 1)
    items: list[HistoryItem] = []
    for key, item in records:
        if len(items) == limit:
            return items, f"{view}:{position[0]}:{position[1]}:{position[2]}"
        items.append(item)
        position = key
    return items, None


def _session(
    db: sqlite3.Connection, conversation: str, before: Position
) -> Iterator[tuple[Position, HistoryItem]]:
    # One run stores an append-only JSON transcript. Seek within it before reading older runs.
    batches = db.execute(
        "SELECT h.seq,h.run_id,j.messages,h.summaries,j.status,j.error,d.completed_at,"
        "json_extract(coalesce(c.data,n.data),'$.occurred_at') FROM session_history h "
        "JOIN dispatch_jobs j ON j.job_id=h.run_id "
        "LEFT JOIN conversation_events c ON c.event_id=j.event_id "
        "LEFT JOIN notification_events n ON n.event_id=j.event_id "
        "LEFT JOIN outputs o ON o.job_id=h.run_id AND o.is_final=1 "
        "LEFT JOIN dialogue_entries d ON d.output_id=o.output_id "
        "WHERE h.conversation_id=? AND h.seq<=? ORDER BY h.seq DESC",
        (conversation, before[0]),
    )
    for seq, run_id, messages, summaries, status, error, completed_at, triggered_at in batches:
        transcript = json.loads(messages)
        markers = json.loads(summaries)
        if not markers and error and error.startswith("SummaryError:"):
            # Before v70 only the error was saved. The last successful checkpoint belongs
            # to a different request and must never be shown as the failed output.
            reason = (
                "摘要超出预算" if "exceeds" in error else "模型未返回可用的完整摘要"
            )
            markers.append({
                "position": len(transcript), "at": None,
                "detail": {"status": "failed", "error": reason + "，旧版未保存本次原文"},
            })

        # A summary after N messages precedes message N (zero based). The third
        # coordinate distinguishes repeated attempts at the same boundary.
        pending: dict[int, list[tuple[int, dict[str, Any]]]] = {}
        for ordinal, marker in enumerate(markers, 1):
            boundary = min(marker["position"], len(transcript))
            pending.setdefault(boundary, []).append((ordinal, marker))
        end = min(before[1], len(transcript)) if before[0] == seq else len(transcript)
        for index in range(end, -1, -1):
            info = TranscriptInfo(run_id=run_id)
            if triggered_at is not None:
                info["run_triggered_at"] = triggered_at
            if index < len(transcript) and (seq, index, _MAX) < before:
                row = _message(f"history-{seq}-{index}", transcript[index], info=info.copy())
                if completed_at and index == len(transcript) - 1 and row.role == "assistant":
                    row = replace(row, occurred_at=completed_at)
                yield (seq, index, _MAX), row
            for ordinal, marker in reversed(pending.get(index, [])):
                if (seq, index, ordinal) >= before:
                    continue
                detail = marker["detail"]
                if detail["status"] == "running" and status != "running":
                    detail.update(status="cancelled", error="运行已结束，未收到完整摘要")
                text = detail.pop("text", "")
                yield (seq, index, ordinal), HistoryItem(
                    f"summary-{seq}-{ordinal}", "summary", "上下文摘要", marker["at"], text,
                    transcript=TranscriptInfo(
                        **info, summary=detail, is_error=detail["status"] == "failed"
                    ),
                )


def _agent_history(
    db: sqlite3.Connection, user: str, view: str, before: Position, selected_run: int | None
) -> Iterator[tuple[Position, HistoryItem]]:
    agent, label = _AGENT_VIEWS[view]
    params = [user, agent, before[0]]
    run_filter = ""
    if selected_run is not None:
        params.append(selected_run)
        run_filter = " AND id=?"
    runs: Iterator[sqlite3.Row] = db.execute(
        "SELECT id,channel,status,started_at,finished_at,error FROM agent_runs "
        f"WHERE user_id=? AND agent=? AND id<=?{run_filter} ORDER BY id DESC",
        params,
    )
    if selected_run is not None:
        row = next(runs, None)
        if row is None:
            raise LookupError("Unknown agent run")
        runs = iter((row,))
    for run_id, channel, status, started, finished, error in runs:
        run = AgentRunInfo(
            id=run_id, channel=channel, status=status, started_at=started,
            finished_at=finished, error=error,
        )
        messages = db.execute(
            "SELECT seq,occurred_at,message FROM agent_run_messages "
            "WHERE run_id=? AND seq<? ORDER BY seq DESC",
            (run_id, before[1] if run_id == before[0] else _MAX),
        )
        empty = True
        for seq, at, payload in messages:
            empty = False
            msg = json.loads(payload)
            item = _message(f"agent-run-{run_id}-{seq}", msg, assistant=label, user="任务输入")
            if msg.get("is_error"):
                item = replace(item, source=item.source + "（失败）")
            yield (run_id, seq, 0), replace(item, occurred_at=at, run=run)
        # Expose attempts that finished or failed before producing their first message.
        # When resuming within a run, its earlier messages may simply be exhausted.
        if empty and run_id != before[0]:
            yield (run_id, 0, 0), HistoryItem(
                f"agent-run-{run_id}-0", "event", label, started, "", run=run,
            )


def _message(
    id_: str, msg: dict[str, Any], *, assistant: str = "主 Agent", user: str = "用户原话",
    info: TranscriptInfo | None = None,
) -> HistoryItem:
    if info is None:
        info = TranscriptInfo()
    role = msg["role"]
    if role == "tool":
        info["tool_name"] = msg["name"]
        if "tool_call_id" in msg:
            info["tool_call_id"] = msg["tool_call_id"]
        if "is_error" in msg:
            info["is_error"] = msg["is_error"]
        return HistoryItem(
            id_, role, f"工具 · {msg['name']}", None, msg["content"], transcript=info,
        )
    text = msg["text"]
    if role == "assistant":
        parts = [text] if text else []
        calls = msg.get("tool_calls", [])
        if calls:
            info["assistant_text"] = text
            info["tool_calls"] = [
                HistoryToolCall(id=call["id"], name=call["name"], arguments=call["arguments"])
                for call in calls
            ]
        for call in calls:
            args = json.dumps(call["arguments"], ensure_ascii=False)
            parts.append(f"{call['name']}({args})")
        return HistoryItem(id_, role, assistant, None, "\n".join(parts), transcript=info)
    timestamp = msg.get("timestamp")
    # Some timeline envelopes include the end of a range and validity notes after the ISO instant.
    when = re.split(r" 至 |（", timestamp, maxsplit=1)[0] if timestamp else None
    if when:
        try:
            when = timestamp_text(datetime.fromisoformat(when))
        except ValueError:
            when = None
    return HistoryItem(id_, role, msg.get("origin") or user, when, text, transcript=info)


def _perception_run_item(
    db: sqlite3.Connection, user: str, room: str, run_id: int, timeline_at: str
) -> HistoryItem:
    row = db.execute(
        "SELECT r.id,r.channel,r.status,r.started_at,r.finished_at,r.error,"
        "t.bucket_score,t.threshold,t.is_continuation "
        "FROM agent_runs r LEFT JOIN perception_run_triggers t ON t.run_id=r.id "
        "WHERE r.id=? AND r.user_id=?",
        (run_id, user),
    ).fetchone()
    reads = db.execute(
        "SELECT i.activity_id,i.occurred_at,json_extract(i.data,'$.device_id') AS device_id,"
        "rr.via,rr.text,m.credited_points AS points "
        "FROM perception_run_reads rr JOIN activity_items i ON i.seq=rr.activity_seq "
        "JOIN activity_deliveries d ON d.activity_seq=i.seq AND d.conversation_id=? "
        "LEFT JOIN activity_projections m ON m.activity_seq=i.seq "
        "WHERE rr.run_id=? AND i.user_id=? ORDER BY rr.position",
        (room, run_id, user),
    ).fetchall()
    members = tuple(
        ActivityRef(
            id=str(r["activity_id"]),
            device_id=str(r["device_id"]),
            occurred_at=timestamp_text(datetime.fromtimestamp(r["occurred_at"], UTC)),
            via=str(r["via"]),
            text=str(r["text"]),
            points=r["points"],
        )
        for r in reads
    )
    run = AgentRunInfo(
        id=int(row["id"]),
        channel=str(row["channel"]),
        status=str(row["status"]),
        started_at=str(row["started_at"]),
        finished_at=row["finished_at"],
        error=row["error"],
    )
    if row["bucket_score"] is not None and row["threshold"] is not None:
        run["trigger"] = RunTriggerInfo(
            bucket_score=int(row["bucket_score"]),
            threshold=int(row["threshold"]),
            is_continuation=bool(row["is_continuation"]),
        )
    return HistoryItem(
        f"perception-run-{run_id}",
        "event",
        "感知 Agent",
        timeline_at,
        "",
        layer="perception",
        run=run,
        members=members,
    )


def _event_duration(event: EventRecord) -> float | None:
    value = event.payload.get("value")
    if not isinstance(value, dict):
        return None
    if event.payload.get("state_key") == AUDIO_RECORDING_STATE_KEY:
        samples = value.get("samples")
        rate = value.get("sample_rate")
        if (
            isinstance(samples, int)
            and not isinstance(samples, bool)
            and isinstance(rate, int)
            and not isinstance(rate, bool)
            and rate > 0
        ):
            return samples / rate
        return None
    seconds = value.get("duration_seconds")
    if isinstance(seconds, (int, float)) and not isinstance(seconds, bool) and seconds >= 0:
        return float(seconds)
    return None


def _is_pending_perception(event: EventRecord, filter_reason: str | None) -> bool:
    if filter_reason is not None:
        return False
    state_key = event.payload.get("state_key")
    if state_key == AUDIO_RECORDING_STATE_KEY:
        return event.payload.get("audio_transcription") in ("pending", "retrying")
    if state_key == LOCATION_STATE_KEY:
        return "map_location" not in event.payload
    return False


def _journal(
    db: sqlite3.Connection,
    user: str,
    conversation: str,
    view: str,
    before: Position,
    count: int,
) -> Iterator[tuple[Position, HistoryItem]]:
    table = f"{view}_events"
    # (time, journal seq, run id): a trigger sorts immediately after its source,
    # even when other events share the timestamp or more than one attempt reads it.
    time = _EVENT_TIME.replace("json_extract(data,", "json_extract(e.data,")
    scopes = ["e.conversation_id=:c"]
    if view == "perception":
        scopes.append("e.conversation_id IS NULL")
    candidates = " UNION ALL ".join(
        f"SELECT * FROM (SELECT {time} t,e.seq n,e.event_id,"
        "json_extract(e.data,'$.occurred_at') at "
        f"FROM {table} e WHERE e.user_id=:u AND {scope} AND {time}<=:t "
        f"AND ({time},e.seq,0)<(:t,:n,:k) ORDER BY {time} DESC,e.seq DESC LIMIT :count)"
        for scope in scopes
    )
    rows = "SELECT t,n,0 k,event_id ref FROM journal"
    if view == "perception":
        # Every eligible anchored marker has an eligible underlying journal row. The
        # bounded page therefore covers anchors without scanning the whole journal.
        rows += """
            UNION ALL SELECT j.t,j.n,g.run_id,j.at FROM journal j
            CROSS JOIN activity_items a ON a.activity_id IN (j.event_id,j.event_id||':visual')
            JOIN perception_run_triggers g ON g.anchor_seq=a.seq AND g.is_continuation=0
            WHERE (j.t,j.n,g.run_id)<(:t,:n,:k)
        """
        # Continuations and runs whose anchor is outside this room use their actual
        # start. At the same millisecond they follow all event/anchor pairs. Only
        # this immutable batch range or an actual tool read can give a room access.
        rows += f"""
            UNION ALL SELECT * FROM (
                SELECT {_RUN_TIME} t,:last n,r.id k,r.started_at ref FROM agent_runs r
                JOIN perception_run_triggers g ON g.run_id=r.id
                LEFT JOIN activity_items a ON a.seq=g.anchor_seq
                LEFT JOIN perception_events e
                    ON e.event_id=json_extract(a.data,'$.source_event_ids[0]')
                AND (e.conversation_id=:c OR e.conversation_id IS NULL)
                WHERE r.user_id=:u AND r.agent='perception'
                AND (g.is_continuation=1 OR e.seq IS NULL)
                AND {_RUN_TIME} BETWEEN COALESCE((
                    SELECT t FROM journal ORDER BY t DESC,n DESC LIMIT 1 OFFSET :tail
                ),:first) AND :t AND ({_RUN_TIME},:last,r.id)<(:t,:n,:k)
                AND (
                    EXISTS(SELECT 1 FROM activity_deliveries d
                        JOIN activity_items i ON i.seq=d.activity_seq
                        JOIN activity_projections p ON p.activity_seq=i.seq
                        WHERE d.conversation_id=:c AND d.activity_seq>g.after_seq
                        AND d.activity_seq<=g.through_seq AND i.canonical_change
                        AND p.perception_line!='')
                    OR EXISTS(SELECT 1 FROM perception_run_reads rr JOIN activity_deliveries d
                        ON d.activity_seq=rr.activity_seq AND d.conversation_id=:c
                        WHERE rr.run_id=r.id)
                ) ORDER BY {_RUN_TIME} DESC,r.id DESC LIMIT :count
            )
        """
    params = {
        "u": user,
        "c": conversation,
        "t": before[0],
        "n": before[1],
        "k": before[2],
        "first": -_MAX,
        "last": _MAX,
        "tail": count - 1,
        "count": count,
    }
    page = db.execute(
        f"WITH journal AS ({candidates}) SELECT * FROM ({rows}) "
        "ORDER BY t DESC,n DESC,k DESC LIMIT :count", params,
    ).fetchall()

    projected: dict[str, Projection] = {}
    if view == "perception" and (ids := [str(row[3]) for row in page if row[2] == 0]):
        projected = projections(db, user, conversation, ids)

    for moment, number, run_id, ref in page:
        position = (int(moment), int(number), int(run_id))
        if run_id:
            yield position, _perception_run_item(db, user, conversation, run_id, ref)
            continue

        fields = "data,filter_reason" if view == "perception" else "data"
        data = db.execute(f"SELECT {fields} FROM {table} WHERE event_id=?", (ref,)).fetchone()
        event = EventRecord.model_validate_json(data[0])
        part_info = projected.get(str(ref))
        entry = _event(
            event,
            projection=part_info,
            filter_reason=data["filter_reason"] if view == "perception" else None,
        )
        if view == "perception":
            pending = _is_pending_perception(event, data["filter_reason"])
            filter_result = (
                "filtered"
                if data["filter_reason"]
                else "pending"
                if pending
                else entry.filter_result
            )
            entry = replace(
                entry,
                layer="perception",
                filter_result=filter_result,
                usage=visit_usage(
                    part_info.tokens if part_info else 0,
                    event.device_id,
                    _event_duration(event),
                ),
                salience=salience_info(
                    part_info,
                    pending_processing=pending or (
                        not data["filter_reason"]
                        and event.payload.get("image_recognition")
                        in ("pending", "retrying", "awaiting_model")
                    ),
                ),
            )
        yield position, entry


def _event(
    event: EventRecord,
    *,
    projection: Projection | None = None,
    filter_reason: str | None = None,
) -> HistoryItem:
    when = timestamp_text(event.occurred_at)
    if event.layer in {"conversation", "notification"}:
        msg = event_message(event)
        return HistoryItem(
            event.event_id,
            "user",
            msg.origin or event.device_id,
            when,
            str(event.payload["text"]) if event.layer == "conversation" else msg.text,
            media=(event,)
            if event.payload.get("image_hashes") or event.payload.get("documents")
            else (),
        )
    activity = perception_activity(event)
    msg = activity_message(activity)
    result = "unprojected"
    if filter_reason:
        result = "filtered"
    elif projection is not None and (projection.has_projection or projection.threshold is not None):
        if event.payload.get("state_key") == AUDIO_RECORDING_STATE_KEY:
            result = "kept" if projection.has_projection else "unprojected"
        else:
            threshold = projection.threshold if projection.threshold is not None else 8
            decisions: list[RuleDecision] = []
            if (
                filter_perception(
                    activity,
                    decisions,
                    threshold=threshold,
                    deduct_short=projection.deduct_short,
                )
                is None
            ):
                result = "filtered"
            elif any(
                not row["kept"] or (row["kind"] == "input" and row["action"] == "redacted")
                for row in decisions
            ):
                result = "partial"
            else:
                result = "kept"
    text = msg.text
    if filter_reason == "before_perception_trigger":
        if event.payload.get("state_key") == AUDIO_RECORDING_STATE_KEY:
            text = "录音片段已按触发时间过滤"
        elif event.payload.get("state_key") == LOCATION_STATE_KEY:
            text = "位置记录已按触发时间过滤"
    return HistoryItem(
        event.event_id,
        "event",
        origin_text("感知", event.device_id, event.source_id),
        when,
        text,
        media=(event,),
        raw=event,
        filter_result=result,
    )
