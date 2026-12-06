"""Read filtering, projected text and context delivery for an observed event."""

import sqlite3
from typing import Any

from purin.events.core.activity import perception_activity
from purin.events.core.perception_rules import (
    SHORT_DWELL_SECONDS,
    RuleDecision,
    filter_perception,
)
from purin.events.core.timeline_compression import TimelinePolicy
from purin.events.core.types import EventRecord
from purin.events.storage.perception_trace import message_refs
from purin.events.storage.read_snapshot import read_snapshot


def perception_stages(
    db: sqlite3.Connection,
    user: str,
    conversation: str,
    event_id: str,
    policy: TimelinePolicy,
) -> dict[str, Any]:
    """Inspect a reported event and its projections for this conversation."""
    params = {
        "user": user,
        "conversation": conversation,
        "event": event_id,
        "visual": event_id + ":visual",
    }
    with read_snapshot(db):
        raw = db.execute(
            "SELECT data,filter_reason FROM perception_events WHERE event_id=:event "
            "AND user_id=:user AND (conversation_id IS NULL OR conversation_id=:conversation)",
            params,
        ).fetchone()
        if raw is None:
            raise LookupError("Unknown perception")
        event = EventRecord.model_validate_json(raw[0])
        rows = db.execute(
            "SELECT i.activity_id,i.occurred_at,m.dwell_threshold,m.deduct_short,m.perception_line,"
            "m.perception_tokens,d.applied FROM activity_items i "
            "CROSS JOIN activity_deliveries d ON d.activity_seq=i.seq "
            "AND d.conversation_id=:conversation "
            "JOIN activity_projections m ON m.activity_seq=i.seq "
            "WHERE i.user_id=:user AND i.activity_id IN (:event,:visual) "
            "AND json_extract(i.data,'$.source_event_ids[0]')=:event "
            "AND m.perception_line IS NOT NULL ORDER BY i.occurred_at,i.seq",
            params,
        ).fetchall()
        decisions: list[RuleDecision] = []
        threshold = rows[0]["dwell_threshold"] if rows else SHORT_DWELL_SECONDS
        kept = (
            filter_perception(
                perception_activity(event),
                decisions,
                threshold=threshold,
                deduct_short=not rows or bool(rows[0]["deduct_short"]),
            )
            if rows or raw["filter_reason"] == "short_dwell"
            else None
        )
        return {
            "context_messages": message_refs(db, user, conversation, [event_id], policy).get(
                event_id, []
            ),
            "dwell_threshold_seconds": threshold,
            "filter_reason": raw["filter_reason"],
            "decisions": decisions,
            "retained": kept.content if kept is not None else None,
            "parts": [
                {
                    "kind": "observation" if row["activity_id"] == event_id else "visual",
                    "text": row["perception_line"],
                    "tokens": row["perception_tokens"],
                    "delivered": bool(row["applied"]),
                }
                for row in rows
            ],
        }
