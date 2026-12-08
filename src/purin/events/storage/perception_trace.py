"""Projection token and salience point summaries for observed perception events."""

import json
import sqlite3
from dataclasses import dataclass, field
from typing import Literal, TypedDict


class TimelineUsage(TypedDict):
    tokens: int
    tokenizer: Literal["deepseek-v4"]
    devices: list[str]
    duration_seconds: float | None


class SalienceInfo(TypedDict):
    points: int
    raw_points: int
    credited_points: int | None
    visual_points: int
    capped: bool
    batch_caps: list[int]
    urgent: bool
    status: Literal["scored", "pending"]


@dataclass
class Projection:
    has_projection: bool = False
    threshold: int | None = None
    deduct_short: bool = True
    tokens: int = 0
    raw_points: int = 0
    credited_total: int = 0
    visual_points: int = 0
    urgent: bool = False
    all_scored: bool = True
    batch_caps: set[int] = field(default_factory=set)


def projections(
    db: sqlite3.Connection, user: str, conversation: str, ids: list[str]
) -> dict[str, Projection]:
    result: dict[str, Projection] = {}
    for (
        event,
        activity_id,
        threshold,
        deduct_short,
        tokens,
        line,
        raw_points,
        is_urgent,
        credited_points,
        applied_batch_cap,
    ) in db.execute(
        "SELECT json_extract(i.data,'$.source_event_ids[0]'),i.activity_id,"
        "m.dwell_threshold,m.deduct_short,m.perception_tokens,m.perception_line,"
        "m.raw_points,m.is_urgent,m.credited_points,m.applied_batch_cap "
        "FROM json_each(?) ids CROSS JOIN activity_items i ON i.activity_id=ids.value "
        "CROSS JOIN activity_deliveries d ON d.activity_seq=i.seq AND d.conversation_id=? "
        "JOIN activity_projections m ON m.activity_seq=i.seq "
        "WHERE i.user_id=? AND m.perception_line IS NOT NULL",
        (json.dumps(ids + [id_ + ":visual" for id_ in ids]), conversation, user),
    ):
        part = result.setdefault(str(event), Projection())
        part.threshold = threshold
        part.deduct_short = bool(deduct_short)
        part.tokens += int(tokens or 0)
        if line:
            part.has_projection = True
        raw_val = int(raw_points or 0)
        eff_val = int(credited_points or 0)
        if credited_points is None and raw_val > 0:
            part.all_scored = False
        if applied_batch_cap is not None:
            part.batch_caps.add(int(applied_batch_cap))
        part.raw_points += raw_val
        part.credited_total += eff_val
        if str(activity_id).endswith(":visual"):
            part.visual_points += eff_val
        if is_urgent and raw_val > 0:
            part.urgent = True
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


def salience_info(
    projection: Projection | None, *, pending_processing: bool = False
) -> SalienceInfo:
    if projection is None or not projection.has_projection:
        if pending_processing:
            return SalienceInfo(
                points=0,
                raw_points=0,
                credited_points=None,
                visual_points=0,
                capped=False,
                batch_caps=[],
                urgent=False,
                status="pending",
            )
        return SalienceInfo(
            points=0,
            raw_points=0,
            credited_points=0,
            visual_points=0,
            capped=False,
            batch_caps=[],
            urgent=False,
            status="scored",
        )
    scored = projection.all_scored and not pending_processing
    return SalienceInfo(
        points=projection.credited_total,
        raw_points=projection.raw_points,
        credited_points=projection.credited_total if projection.all_scored else None,
        visual_points=projection.visual_points,
        capped=bool(projection.batch_caps),
        batch_caps=sorted(projection.batch_caps),
        urgent=projection.urgent,
        status="scored" if scored else "pending",
    )
