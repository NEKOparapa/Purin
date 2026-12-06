"""活动投影和会话合并时间线。"""

from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from purin.events.core.activity import (
    ActivityItem,
    timeline_line,
)
from purin.events.core.perception_rules import (
    SHORT_DWELL_SECONDS,
    perception_line,
)
from purin.events.core.perception_tokens import count_tokens
from purin.events.core.presentation import body_value, timestamp_text
from purin.events.storage import merged_timeline
from purin.events.storage.codec import (
    encode_json,
)

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


class TimelineStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def _project_activity(
        self,
        item: ActivityItem,
        *,
        source_seq: int | None = None,
    ) -> bool:
        """在事务内投影活动，并返回是否新增了感知 Agent 可读的变化。"""
        content = encode_json(body_value(item.content))
        if item.valid_until is not None:
            content = encode_json([body_value(item.content), timestamp_text(item.valid_until)])
        head = self._store._connection.execute(
            "SELECT source_seq,occurred_at,content FROM activity_heads "
            "WHERE user_id=? AND activity_key=?",
            (item.user_id, item.activity_key),
        ).fetchone()
        instant = item.occurred_at.timestamp()
        if head is not None and item.kind == "perception":
            if source_seq is not None and head["source_seq"] is not None:
                if source_seq <= head["source_seq"]:
                    return False
            elif instant < head["occurred_at"]:
                return False
        changed = head is None or head["content"] != content
        self._store._connection.execute(
            "INSERT INTO activity_heads(user_id,activity_key,source_seq,occurred_at,content) "
            "VALUES(?,?,?,?,?) ON CONFLICT(user_id,activity_key) DO UPDATE SET "
            "source_seq=excluded.source_seq,occurred_at=excluded.occurred_at,"
            "content=excluded.content",
            (item.user_id, item.activity_key, source_seq, instant, content),
        )
        targets = self._store._connection.execute(
            "SELECT c.conversation_id FROM conversations c WHERE user_id=? "
            "AND (? IS NULL OR c.conversation_id=?) AND (SELECT i.content "
            "FROM activity_deliveries d JOIN activity_items i ON i.seq=d.activity_seq "
            "WHERE d.conversation_id=c.conversation_id AND d.activity_key=? "
            "ORDER BY d.activity_seq DESC LIMIT 1) IS NOT ?",
            (item.user_id, item.conversation_id, item.conversation_id, item.activity_key, content),
        ).fetchall()
        if not changed and not targets:
            return False
        cursor = self._store._connection.execute(
            "INSERT INTO activity_items(activity_id,user_id,activity_key,occurred_at,"
            "content,data,canonical_change) VALUES(?,?,?,?,?,?,?)",
            (
                item.activity_id,
                item.user_id,
                item.activity_key,
                instant,
                content,
                item.model_dump_json(),
                changed,
            ),
        )
        for target in targets:
            conversation = target["conversation_id"]
            self._store._connection.execute(
                "INSERT INTO activity_deliveries(conversation_id,activity_seq,activity_key) "
                "VALUES(?,?,?)",
                (conversation, cursor.lastrowid, item.activity_key),
            )
        assert cursor.lastrowid is not None
        if item.kind == "perception":
            line, threshold, deduct_short = self._perception_line(item)
        else:
            line, threshold, deduct_short = timeline_line(item), SHORT_DWELL_SECONDS, True
        self._store._connection.execute(
            "INSERT INTO activity_projections(activity_seq,is_slice,dwell_threshold,deduct_short,"
            "perception_tokens,perception_line) VALUES(?,?,?,?,?,?)",
            (
                cursor.lastrowid,
                item.kind == "slice",
                threshold,
                deduct_short,
                count_tokens(line),
                line if item.kind == "perception" else None,
            ),
        )
        for target in targets:
            room = target["conversation_id"]
            merged_timeline.add(self._store._connection, room, cursor.lastrowid, item, line)
        return changed

    def _perception_line(self, item: ActivityItem) -> tuple[str, int, bool]:
        source = (
            self._store.get_event(item.source_event_ids[0])
            if item.event_type == "desktop.visual" and isinstance(item.content, str)
            else None
        )
        threshold = SHORT_DWELL_SECONDS
        deduct_short = True
        if source:
            stored = self._store._connection.execute(
                "SELECT m.dwell_threshold,m.deduct_short FROM activity_items i "
                "JOIN activity_projections m "
                "ON m.activity_seq=i.seq WHERE i.activity_id=?",
                (source.event_id,),
            ).fetchone()
            if stored:
                threshold, deduct_short = stored[0], bool(stored[1])
        line = perception_line(
            item,
            source,
            threshold=threshold,
            deduct_short=deduct_short,
            zone=ZoneInfo(self._store.timeline_policy.timezone),
        )
        return line, threshold, deduct_short

    def list_activity(
        self, *, user_id: str, conversation_id: str | None = None, limit: int = 100
    ) -> tuple[ActivityItem, ...]:
        """最新 N 个变化按发生时间正序返回；可按会话查询其实际投递范围。"""
        self._store._ensure_open()
        self._store._check_scope(conversation_id, user_id)
        rows = self._store._connection.execute(
            "SELECT i.data FROM activity_items i WHERE i.user_id=? AND "
            "((? IS NULL AND i.canonical_change=1) OR EXISTS (SELECT 1 FROM activity_deliveries d "
            "WHERE d.activity_seq=i.seq AND d.conversation_id=?)) "
            "ORDER BY i.occurred_at DESC,i.seq DESC LIMIT ?",
            (user_id, conversation_id, conversation_id, self._store._limit(limit)),
        ).fetchall()
        return tuple(ActivityItem.model_validate_json(row["data"]) for row in reversed(rows))
