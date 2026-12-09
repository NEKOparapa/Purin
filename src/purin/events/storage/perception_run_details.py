"""Read the observed activities and the saved model input of one perception run."""

import json
import re
import sqlite3
from collections import Counter
from typing import NamedTuple, NotRequired, TypedDict
from zoneinfo import ZoneInfo

from purin.events.core.activity import ActivityItem, timeline_line
from purin.events.core.desktop import WINDOW_SPAN_STATE_KEY
from purin.events.core.desktop_input import redact_input_text
from purin.events.core.presentation import timestamp_text
from purin.events.storage.audit import redact_audit_value
from purin.memory.security import redact


class RawActivity(TypedDict):
    id: str
    device_id: str
    occurred_at: str
    text: str


class RunActivities(TypedDict):
    raw: list[RawActivity]
    formatted: str | None
    partial: bool
    paragraph_breaks: NotRequired[list[int]]


class _SavedSection(NamedTuple):
    text: str
    rows: list[str]
    paragraph_breaks: list[int]


def _paragraph_breaks(parts: list[str]) -> list[int]:
    """Zero-based lines at which the viewer can add space between adjacent records."""
    breaks = []
    start = 0
    previous_ends_with_text = False
    for part in parts:
        if previous_ends_with_text and part.partition("\n")[0].strip():
            breaks.append(start)
        start += part.count("\n") + 1
        previous_ends_with_text = bool(part.rpartition("\n")[2].strip())
    return breaks


def _raw_activity(item: ActivityItem, zone: ZoneInfo) -> RawActivity:
    # This is a freshly decoded activity, before projection/dwell filtering. Apply
    # the input masks before rendering, including to stand-alone verification codes.
    content = item.content
    if isinstance(content, dict) and content.get("state_key") == WINDOW_SPAN_STATE_KEY:
        value = content.get("value")
        segments = value.get("input_segments") if isinstance(value, dict) else None
        if isinstance(segments, list):
            for row in segments:
                if isinstance(row, dict) and isinstance(text := row.get("text"), str):
                    row["text"] = redact_input_text(text)
    protected = item.model_copy(update={"content": redact_audit_value(content)})
    return RawActivity(
        id=item.activity_id, device_id=item.device_id, occurred_at=timestamp_text(item.occurred_at),
        text=redact(timeline_line(protected, zone=zone)),
    )


_DATE = r"(?:[0-9]{4}年)?[0-9]{1,2}月[0-9]{1,2}日 "
_CLOCK = r"[0-9]{2}:[0-9]{2}(?: [+-][0-9]{4})?"
_HEADERS = re.compile(
    rf"^(?:{_DATE}{_CLOCK}(?:–(?:{_DATE})?{_CLOCK})?（[\w/+.-]+）｜(?P<modern>[0-9]+) 条活动\n\n"
    r"|【本批(?:感知活动（共 |合并线（感知与切片，共 |新增多端感知与切片记录（共 )"
    r"(?P<old>[0-9]+) 条）】\n)", re.MULTILINE,
)
_RECEIPTS = "\n\n【新到的感知工具回执】\n"


def _rendered_rows(body: str, snapshots: list[str]) -> list[str] | None:
    """Allow reordered and merged members but require every byte to be accounted for."""
    remaining = Counter(snapshots)
    candidates = sorted((s for s in remaining if s), key=len, reverse=True)
    rendered: list[str] = []
    offset = 0
    while offset < len(body):
        for line in candidates:
            end = offset + len(line)
            if remaining[line] and body.startswith(line, offset) and (
                end == len(body) or body[end] == "\n"
            ):
                rendered.append(line)
                remaining[line] -= 1
                offset = end + 1
                break
        else:
            return None
    return rendered if set(rendered) == set(snapshots) else None


def _without_receipts(prompt: str) -> str:
    # The server appends one encoded JSON object per receipt. A delimiter in an
    # activity or the daily note is ordinary input and must not truncate the batch.
    main, marker, tail = prompt.rpartition(_RECEIPTS)
    if marker and tail:
        for line in tail.splitlines():
            if line == "[敏感信息已隐藏]":
                continue
            try:
                receipt = json.loads(line)
            except ValueError:
                break
            if not isinstance(receipt, dict) or not {"run_id", "type", "result"} <= receipt.keys():
                break
        else:
            return main
    return prompt


def _saved_section(
    prompt: str, reads: list[sqlite3.Row],
) -> _SavedSection | None:
    lines = [str(row["text"]) for row in reads]
    candidates = [prompt]
    without_receipts = _without_receipts(prompt)
    if without_receipts != prompt:
        candidates.append(without_receipts)
    found = []
    for candidate in candidates:
        for header in _HEADERS.finditer(candidate):
            if (header["modern"] or header["old"]) != str(len(lines)):
                continue
            body = candidate[header.end():]
            if header["modern"]:
                rendered = _rendered_rows(body, lines)
                if rendered is None:
                    continue
                displayed = rendered
            else:
                labeled = [
                    f"[来源会话 {row['room']}] {row['text']}" if row["room"] else row["text"]
                    for row in reads
                ]
                if body == "\n".join(lines):
                    displayed = lines
                elif body == "\n".join(labeled):
                    displayed = labeled
                else:
                    continue
                rendered = lines
            parts = [header.group().removesuffix("\n"), *displayed]
            found.append(
                _SavedSection(candidate[header.start():], rendered, _paragraph_breaks(parts))
            )
    return found[0] if len(found) == 1 else None


def perception_run_activities(
    db: sqlite3.Connection, user: str, conversation: str, run_id: int, timezone: str,
) -> RunActivities:
    # Match the trigger marker's journal-anchor, immutable range and actual-read
    # visibility in the perception timeline. This also admits a failure before input.
    params = {"user": user, "room": conversation, "run": run_id}
    visible = db.execute(
        """SELECT 1 FROM agent_runs r JOIN perception_run_triggers g ON g.run_id=r.id
           WHERE r.id=:run AND r.user_id=:user AND r.agent='perception' AND (
               (NOT g.is_continuation AND EXISTS (
                   SELECT 1 FROM activity_items a JOIN perception_events e
                   ON e.event_id=json_extract(a.data,'$.source_event_ids[0]')
                   WHERE a.seq=g.anchor_seq AND a.activity_id IN (e.event_id,e.event_id||':visual')
                   AND e.user_id=:user AND (e.conversation_id=:room OR e.conversation_id IS NULL)))
               OR EXISTS (SELECT 1 FROM activity_deliveries d JOIN activity_items i
                   ON i.seq=d.activity_seq JOIN activity_projections p ON p.activity_seq=i.seq
                   WHERE d.conversation_id=:room AND i.user_id=:user AND i.seq>g.after_seq
                   AND i.seq<=g.through_seq AND i.canonical_change AND p.perception_line!='')
               OR EXISTS (SELECT 1 FROM perception_run_reads rr JOIN activity_deliveries d
                   ON d.activity_seq=rr.activity_seq WHERE rr.run_id=r.id
                   AND d.conversation_id=:room))""", params,
    ).fetchone()
    if visible is None:
        raise LookupError("Unknown perception run")
    reads = db.execute(
        """SELECT rr.text,json_extract(i.data,'$.conversation_id') AS room,
               CASE WHEN d.activity_seq IS NOT NULL THEN i.data END AS data
           FROM perception_run_reads rr JOIN activity_items i ON i.seq=rr.activity_seq
           LEFT JOIN activity_deliveries d ON d.activity_seq=i.seq AND d.conversation_id=:room
               AND i.user_id=:user
           WHERE rr.run_id=:run AND rr.via='batch' ORDER BY rr.position,i.seq""", params,
    ).fetchall()
    zone = ZoneInfo(timezone)
    raw = [
        _raw_activity(ActivityItem.model_validate_json(row["data"]), zone)
        for row in reads if row["data"] is not None
    ]
    scoped = len(raw) < len(reads)
    result = RunActivities(raw=raw, formatted=None, partial=scoped)
    if not raw:
        return result

    message = db.execute(
        """SELECT json_extract(message,'$.perception_batch_text'), json_extract(message,'$.text')
           FROM agent_run_messages WHERE run_id=:run AND seq=1
           AND json_extract(message,'$.role')='user'
           AND json_extract(message,'$.origin')='感知归纳输入'""", params,
    ).fetchone()
    batch = message[0] if message is not None and isinstance(message[0], str) else None
    prompt = message[1] if message is not None and isinstance(message[1], str) else ""
    section = _saved_section(batch or prompt, reads)
    if not scoped:
        result["formatted"] = batch or (section.text if section else None)
        if section and section.text == result["formatted"]:
            result["paragraph_breaks"] = section.paragraph_breaks
    else:
        visible_lines = [str(row["text"]) for row in reads if row["data"] is not None]
        if section:
            counts = Counter(visible_lines)
            visible_lines = []
            for line in section.rows:
                if counts[line]:
                    counts[line] -= 1
                    visible_lines.append(line)
        elif len(set(visible_lines)) != len(visible_lines):
            # Without the original grouping, equal snapshots could be one merged row
            # or several identical rows. The raw members are still available.
            return result
        result["formatted"] = "\n".join(visible_lines) or None
        result["paragraph_breaks"] = _paragraph_breaks(visible_lines)
    return result
