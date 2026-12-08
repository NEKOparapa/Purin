"""Read filtering, projected text and salience points for an observed perception event."""

import sqlite3
from typing import Any

from pydantic import JsonValue

from purin.events.core.activity import AUDIO_RECORDING_STATE_KEY, perception_activity
from purin.events.core.perception_rules import (
    SHORT_DWELL_SECONDS,
    RuleDecision,
    filter_perception,
)
from purin.events.core.types import EventRecord
from purin.events.storage.read_snapshot import read_snapshot


def perception_stages(
    db: sqlite3.Connection,
    user: str,
    conversation: str,
    event_id: str,
) -> dict[str, Any]:
    """Inspect a reported perception event and its projections for this conversation."""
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
            "m.perception_tokens,m.raw_points,m.credited_points FROM activity_items i "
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
        state_key = event.payload.get("state_key")
        kept_content: JsonValue
        if state_key == AUDIO_RECORDING_STATE_KEY:
            kept_content = (
                {"transcript": event.payload.get("transcript")}
                if rows and event.payload.get("transcript")
                else None
            )
        else:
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
            kept_content = kept.content if kept is not None else None
        return {
            "dwell_threshold_seconds": threshold,
            "filter_reason": raw["filter_reason"],
            "audio_transcription": event.payload.get("audio_transcription"),
            "decisions": decisions,
            "retained": kept_content,
            "parts": [
                {
                    "kind": "observation" if row["activity_id"] == event_id else "visual",
                    "text": row["perception_line"],
                    "tokens": row["perception_tokens"],
                    "points": row["credited_points"],
                    "raw_points": int(row["raw_points"] or 0),
                }
                for row in rows
            ],
        }
