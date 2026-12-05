"""感知 Agent 的独立水位、显著性积分桶持久化与只读活动检索。"""

import asyncio
import json
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from purin.events.core.activity import ActivityItem, timeline_line
from purin.events.core.desktop import WINDOW_SPAN_STATE_KEY, compact_window_title
from purin.events.core.perception_rules import perception_line
from purin.events.core.salience import (
    BUCKET_THRESHOLD,
    ROUTINE_BATCH_CAP,
    activity_points,
)

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore

_SCAN_PAGE_SIZE = 64


@dataclass(frozen=True, slots=True)
class PerceptionAgentState:
    user_id: str
    processed_seq: int = 0
    scored_seq: int = 0
    bucket_score: int = 0
    urgent_pending: bool = False
    pending_since: float | None = None
    last_run_at: float | None = None


@dataclass(frozen=True, slots=True)
class IndexedActivity:
    seq: int
    item: ActivityItem
    line: str


class PerceptionAgentStore:
    """独立维护感知 Agent 的消费水位与积分桶，不读写 dispatch_jobs。"""

    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def get_state(self, user_id: str) -> PerceptionAgentState:
        self._store._ensure_open()
        row = self._store._connection.execute(
            "SELECT user_id,processed_seq,scored_seq,bucket_score,urgent_pending,"
            "pending_since,last_run_at FROM perception_agent_state WHERE user_id=?",
            (user_id,),
        ).fetchone()
        if row is None:
            return PerceptionAgentState(user_id=user_id)
        return PerceptionAgentState(
            user_id=str(row["user_id"]),
            processed_seq=int(row["processed_seq"]),
            scored_seq=int(row["scored_seq"]),
            bucket_score=int(row["bucket_score"]),
            urgent_pending=bool(row["urgent_pending"]),
            pending_since=float(row["pending_since"]) if row["pending_since"] is not None else None,
            last_run_at=float(row["last_run_at"]) if row["last_run_at"] is not None else None,
        )

    def _slice_types(self, items: list[ActivityItem]) -> dict[str, str]:
        event_ids = [
            event_id
            for item in items
            if item.kind == "slice"
            for event_id in item.source_event_ids
        ]
        if not event_ids:
            return {}
        rows = self._store._connection.execute(
            "SELECT event_id,json_extract(data,'$.type') FROM slice_events "
            "WHERE event_id IN (SELECT value FROM json_each(?))",
            (json.dumps(event_ids),),
        ).fetchall()
        return {str(row[0]): str(row[1]) for row in rows if row[1] is not None}

    async def refresh_bucket(
        self,
        user_id: str,
        *,
        routine_batch_cap: int = ROUTINE_BATCH_CAP,
        threshold: int = BUCKET_THRESHOLD,
    ) -> PerceptionAgentState:
        """扫描 scored_seq 之后的新活动计入积分桶，每条活动仅计分一次。"""
        current = self.get_state(user_id)
        target = self._store._connection.execute(
            "SELECT MAX(seq) FROM activity_items WHERE user_id=?", (user_id,)
        ).fetchone()[0]
        cursor = current.scored_seq
        if target is None or target <= cursor:
            return current
        routine = urgent = 0
        while cursor < target:
            rows = self._activity_rows(user_id, cursor, target, _SCAN_PAGE_SIZE)
            items = [ActivityItem.model_validate_json(row["data"]) for row in rows]
            page_routine, page_urgent = activity_points(items, slice_types=self._slice_types(items))
            routine += page_routine
            urgent += page_urgent
            cursor = rows[-1]["seq"]
            if cursor < target:
                await asyncio.sleep(0)
        with self._store._transaction():
            latest = self.get_state(user_id)
            if latest != current:
                # Another scan/consumer already advanced the bucket. The next poll can retry.
                return latest
            new_score = current.bucket_score + min(routine, routine_batch_cap) + urgent
            new_urgent = current.urgent_pending or urgent > 0
            now_ts = self._store._now().timestamp()
            pending_since = current.pending_since
            if new_score >= threshold and pending_since is None:
                pending_since = now_ts
            self._store._connection.execute(
                "INSERT INTO perception_agent_state("
                "user_id,processed_seq,scored_seq,bucket_score,urgent_pending,"
                "pending_since,last_run_at"
                ") VALUES(?,?,?,?,?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET "
                "scored_seq=excluded.scored_seq,"
                "bucket_score=excluded.bucket_score,"
                "urgent_pending=excluded.urgent_pending,"
                "pending_since=excluded.pending_since",
                (
                    user_id,
                    current.processed_seq,
                    cursor,
                    new_score,
                    int(new_urgent),
                    pending_since,
                    current.last_run_at,
                ),
            )
            return self.get_state(user_id)

    def _activity_rows(
        self, user_id: str, after_seq: int, through_seq: int, limit: int
    ) -> list[sqlite3.Row]:
        return self._store._connection.execute(
            "SELECT seq,data FROM activity_items WHERE user_id=? AND seq>? AND seq<=? "
            "ORDER BY seq LIMIT ?",
            (user_id, after_seq, through_seq, limit),
        ).fetchall()

    def pending_page(
        self,
        user_id: str,
        *,
        after_seq: int,
        through_seq: int,
        timezone: str,
        limit: int = 120,
    ) -> tuple[int, tuple[IndexedActivity, ...]]:
        """返回实际扫描到的水位和该页通过过滤的活动。"""
        self._store._ensure_open()
        rows = self._activity_rows(user_id, after_seq, through_seq, self._store._limit(limit))
        return (int(rows[-1]["seq"]) if rows else through_seq), self._render_rows(
            rows, ZoneInfo(timezone)
        )

    def acknowledge(self, user_id: str, through_seq: int) -> None:
        """逐段确认本次唤醒。未消费完整个积分批次时保留唤醒资格，供重试续读。"""
        with self._store._transaction():
            self._store._connection.execute(
                "UPDATE perception_agent_state SET processed_seq=? "
                "WHERE user_id=? AND processed_seq<? AND scored_seq>=?",
                (through_seq, user_id, through_seq, through_seq),
            )
            self._store._connection.execute(
                "UPDATE perception_agent_state SET bucket_score=0,urgent_pending=0,"
                "pending_since=NULL,last_run_at=? WHERE user_id=? AND scored_seq=?",
                (self._store._now().timestamp(), user_id, through_seq),
            )

    def recent_dialogue_tail(
        self, user_id: str, *, limit: int = 6
    ) -> tuple[int, tuple[str, ...]]:
        """读取主会话最近若干条对话摘要及最新 dialogue_entries.seq 水位。"""
        self._store._ensure_open()
        latest_row = self._store._connection.execute(
            "SELECT COALESCE(MAX(seq),0) FROM dialogue_entries WHERE user_id=?",
            (user_id,),
        ).fetchone()
        latest_seq = int(latest_row[0]) if latest_row is not None else 0
        rows = self._store._connection.execute(
            "SELECT d.seq,e.data AS event_data,o.text AS output_text "
            "FROM dialogue_entries d "
            "LEFT JOIN conversation_events e ON e.event_id=d.event_id "
            "LEFT JOIN outputs o ON o.output_id=d.output_id "
            "WHERE d.user_id=? ORDER BY d.seq DESC LIMIT ?",
            (user_id, self._store._limit(limit)),
        ).fetchall()
        snippets: list[str] = []
        for row in reversed(rows):
            if row["event_data"] is not None:
                payload = json.loads(row["event_data"]).get("payload", {})
                text = str(payload.get("text", "")).strip()
                if text:
                    snippets.append(f"用户：{text[:240]}")
            elif row["output_text"]:
                text = str(row["output_text"]).strip()
                if text:
                    snippets.append(f"助手：{text[:240]}")
        return latest_seq, tuple(snippets)

    def live_device_anchor(self, user_id: str, *, timezone: str) -> str:
        """显示最近上报的已结束驻留或位置观测，附完整本地日期和时间。"""
        self._store._ensure_open()
        zone = ZoneInfo(timezone)
        state = self.get_state(user_id)
        unprocessed = int(
            self._store._connection.execute(
                "SELECT COUNT(*) FROM activity_items WHERE user_id=? AND seq>?",
                (user_id, state.processed_seq),
            ).fetchone()[0]
        )
        rows = self._store._connection.execute(
            "SELECT activity_key,occurred_at,content FROM activity_heads "
            "WHERE user_id=? AND json_extract(activity_key,'$[0]')='perception' "
            "AND json_extract(activity_key,'$[6]') IN "
            "('desktop.window_span','mobile.app_usage','mobile.location') "
            "ORDER BY occurred_at DESC",
            (user_id,),
        )
        per_device: dict[str, str] = {}
        for row in rows:
            try:
                key_parts = json.loads(row["activity_key"])
                content = json.loads(row["content"])
            except (ValueError, TypeError):
                continue
            if (
                not isinstance(key_parts, list)
                or len(key_parts) < 3
                or key_parts[0] != "perception"
            ):
                continue
            device_id = str(key_parts[2])
            if device_id in per_device:
                continue
            body = content[0] if isinstance(content, list) and content else content
            if not isinstance(body, dict):
                continue
            state_key = body.get("state_key")
            value = body.get("value")
            stamp = datetime.fromtimestamp(float(row["occurred_at"]), UTC).astimezone(zone)
            observed_at = stamp.strftime("%Y-%m-%d %H:%M")
            if state_key == WINDOW_SPAN_STATE_KEY and isinstance(value, dict):
                app = str(value.get("foreground_app") or "").strip()
                raw_title = str(value.get("window_title") or "")
                title = compact_window_title(raw_title, app) if raw_title else ""
                if app:
                    label = f"{app}「{title[:48]}」" if title else app
                    per_device[device_id] = f"{device_id}: {observed_at} 结束使用 {label}"
            elif state_key == "mobile.app_usage" and isinstance(value, dict):
                app = str(value.get("foreground_app") or value.get("app") or "").strip()
                if app:
                    per_device[device_id] = f"{device_id}: {observed_at} 结束使用 {app}"
            elif state_key == "mobile.location":
                addr = ""
                map_loc = body.get("map_location")
                if isinstance(map_loc, dict) and isinstance(map_loc.get("address"), str):
                    addr = map_loc["address"][:40]
                if addr:
                    per_device[device_id] = f"{device_id}: {observed_at} 观测位置 {addr}"
            if len(per_device) >= 3:
                break
        parts = list(per_device.values())
        if not parts and unprocessed == 0:
            return ""
        summary = " | ".join(parts) if parts else "暂无近期设备驻留"
        return f"[最近的设备观测] {summary} | 待归纳新活动: {unprocessed}条"

    async def search_activities(
        self,
        user_id: str,
        *,
        timezone: str,
        minutes_ago: int | None = None,
        query: str | None = None,
        limit: int = 30,
    ) -> tuple[IndexedActivity, ...]:
        """供主 Agent 的 perception_read 工具按时间窗或关键词只读检索原始感知/切片。"""
        self._store._ensure_open()
        zone = ZoneInfo(timezone)
        params: list[object] = [user_id]
        where = "user_id=?"
        if minutes_ago is not None:
            cutoff = self._store._now().timestamp() - minutes_ago * 60.0
            where += " AND occurred_at>=?"
            params.append(cutoff)
        limit = self._store._limit(limit)
        needle = query.strip().casefold() if query else ""
        items: list[IndexedActivity] = []
        before = ""
        cursor: tuple[float, int] | tuple[()] = ()
        while len(items) < limit:
            rows = self._store._connection.execute(
                f"SELECT seq,occurred_at,data FROM activity_items WHERE {where}{before} "
                "ORDER BY occurred_at DESC,seq DESC LIMIT ?",
                (*params, *cursor, _SCAN_PAGE_SIZE),
            ).fetchall()
            for entry in self._render_rows(rows, zone):
                if not needle or needle in entry.line.casefold():
                    items.append(entry)
                    if len(items) == limit:
                        break
            if len(rows) < _SCAN_PAGE_SIZE:
                break
            before = " AND (occurred_at,seq)<(?,?)"
            cursor = (rows[-1]["occurred_at"], rows[-1]["seq"])
            await asyncio.sleep(0)
        return tuple(reversed(items))

    def _render_rows(
        self, rows: list[sqlite3.Row], zone: ZoneInfo
    ) -> tuple[IndexedActivity, ...]:
        results: list[IndexedActivity] = []
        for row in rows:
            seq = int(row["seq"])
            item = ActivityItem.model_validate_json(row["data"])
            if item.kind == "perception":
                source = (
                    self._store.get_event(item.source_event_ids[0])
                    if item.event_type == "desktop.visual" and isinstance(item.content, str)
                    else None
                )
                line = perception_line(item, source, zone=zone)
            else:
                line = timeline_line(item, zone=zone)
            if not line.strip():
                continue
            stamp = item.occurred_at.astimezone(zone).strftime("%Y-%m-%d %H:%M:%S")
            results.append(
                IndexedActivity(seq=seq, item=item, line=f"[{stamp} | {item.device_id}] {line}")
            )
        return tuple(results)
