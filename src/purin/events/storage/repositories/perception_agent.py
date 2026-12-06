"""感知 Agent 的独立水位、显著性积分桶持久化与只读活动检索。"""

import asyncio
import json
import sqlite3
from contextlib import AbstractContextManager
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from purin.events.core.activity import ActivityItem, timeline_line
from purin.events.core.perception_rules import perception_line
from purin.events.core.salience import (
    BUCKET_THRESHOLD,
    ROUTINE_BATCH_CAP,
    activity_points,
)
from purin.events.storage.merged_timeline import entry_text

if TYPE_CHECKING:
    from purin.events.storage.repositories.agent_runs import AgentRun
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
        owner_id: str | None = None,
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
            items = [
                ActivityItem.model_validate_json(row["data"]) for row in rows
                if row["canonical_change"]
            ]
            page_routine, page_urgent = activity_points(items, slice_types=self._slice_types(items))
            routine += page_routine
            urgent += page_urgent
            cursor = rows[-1]["seq"]
            if cursor < target:
                await asyncio.sleep(0)
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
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
            "SELECT seq,data,canonical_change FROM activity_items "
            "WHERE user_id=? AND seq>? AND seq<=? ORDER BY seq LIMIT ?",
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
        """Select a contiguous receipt range and present the original lines in event-time order."""
        self._store._ensure_open()
        rows = self._store._connection.execute(
            "SELECT i.seq,i.data,p.is_slice,p.perception_line,"
            "EXISTS(SELECT 1 FROM slice_revisions WHERE replacement_id=i.activity_id) "
            "revised FROM activity_items i "
            "JOIN activity_projections p ON p.activity_seq=i.seq "
            "WHERE i.user_id=? AND i.seq>? AND i.seq<=? AND i.canonical_change "
            "AND (p.is_slice OR p.perception_line!='') AND (NOT p.is_slice OR "
            "NOT EXISTS(SELECT 1 FROM activity_items newer WHERE newer.user_id=i.user_id "
            "AND newer.activity_key=i.activity_key AND newer.canonical_change "
            "AND newer.seq>i.seq)) ORDER BY i.seq LIMIT ?",
            (user_id, after_seq, through_seq, self._store._limit(limit)),
        ).fetchall()
        if not rows:
            return through_seq, ()

        zone = ZoneInfo(timezone)
        day = None
        selected: list[IndexedActivity] = []
        for row in rows:
            item = ActivityItem.model_validate_json(row["data"])
            local_day = item.occurred_at.astimezone(zone).date()
            if selected and local_day != day:
                break
            day = local_day
            raw = timeline_line(item) if row["is_slice"] else row["perception_line"]
            line = entry_text(item, raw)
            if row["revised"]:
                line = "切片修订 · " + line
            selected.append(IndexedActivity(row["seq"], item, line))

        # Advance in receipt order even if a device reports an older event late.
        cursor = selected[-1].seq
        selected.sort(key=lambda activity: (activity.item.occurred_at, activity.seq))
        return cursor, tuple(selected)

    def pending_publication(self, user: str) -> tuple[int, str] | None:
        row = self._store._connection.execute(
            "SELECT run_id,document FROM perception_daily_publications WHERE user_id=?", (user,),
        ).fetchone()
        return (row["run_id"], row["document"]) if row is not None else None

    def publication_is_current(self, user: str, run_id: int, owner_id: str | None) -> bool:
        if owner_id is not None:
            self._store.sessions._require_scheduler(owner_id)
        return self._store._connection.execute(
            "SELECT 1 FROM perception_daily_publications WHERE user_id=? AND run_id=?",
            (user, run_id),
        ).fetchone() is not None

    def finish_publication(self, user: str, run_id: int, owner_id: str | None) -> None:
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            self._store._connection.execute(
                "DELETE FROM perception_daily_publications WHERE user_id=? AND run_id=?",
                (user, run_id),
            )

    def track_page(
        self, user_id: str, *, after_seq: int, through_seq: int, owner_id: str | None = None,
    ) -> AbstractContextManager["AgentRun"]:
        """Commit this cursor together with the successful run and its tool receipts."""
        return self._store.agent_runs.track(
            user_id, "perception", "activity", batch_key=str(after_seq), owner_id=owner_id,
            commit_progress=partial(self._advance_cursor, user_id, through_seq),
        )

    def acknowledge(self, user_id: str, through_seq: int, *, owner_id: str | None = None) -> None:
        """Advance an empty page without starting a model run."""
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            self._advance_cursor(user_id, through_seq)

    def _advance_cursor(self, user_id: str, through_seq: int) -> None:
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

    async def search_activities(
        self,
        user_id: str,
        *,
        timezone: str,
        minutes_ago: int | None = None,
        query: str | None = None,
        limit: int = 30,
    ) -> tuple[IndexedActivity, ...]:
        """供感知和记忆 Agent 按时间窗或关键词检索独立的原始活动明细。"""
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
