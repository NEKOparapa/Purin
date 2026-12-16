"""感知 Agent 的独立水位、显著性积分桶持久化与只读活动检索。"""

import asyncio
import sqlite3
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from purin.events.core.activity import AUDIO_RECORDING_STATE_KEY, ActivityItem, timeline_line
from purin.events.core.perception_rules import SHORT_DWELL_SECONDS, perception_line
from purin.events.core.presentation import timestamp_text
from purin.events.core.salience import (
    BUCKET_THRESHOLD,
    ROUTINE_BATCH_CAP,
)

if TYPE_CHECKING:
    from purin.events.storage.repositories.agent_runs import AgentRun
    from purin.events.storage.sqlite import SQLiteStore

_SCAN_PAGE_SIZE = 64


def update_trigger_cutoffs(db: sqlite3.Connection, *, run_id: int | None = None) -> None:
    # Both timestamps are UTC ISO strings. Drop Z so a whole second sorts before its fractions.
    # A visual credit is anchored to the original visit, which may end after the screenshot.
    scope = "WHERE t.run_id=?" if run_id is not None else ""
    db.execute(
        "INSERT INTO perception_agent_state(user_id,trigger_cutoff_utc) "
        "SELECT r.user_id,MAX(rtrim(COALESCE(json_extract(e.data,'$.occurred_at'),"
        "r.started_at),'Z')) FROM perception_run_triggers t "
        "JOIN agent_runs r ON r.id=t.run_id "
        "LEFT JOIN activity_items i ON i.seq=t.anchor_seq AND t.is_continuation=0 "
        "LEFT JOIN perception_events e ON e.event_id=json_extract(i.data,'$.source_event_ids[0]') "
        f"{scope} GROUP BY r.user_id "
        "ON CONFLICT(user_id) DO UPDATE SET trigger_cutoff_utc="
        "MAX(perception_agent_state.trigger_cutoff_utc,excluded.trigger_cutoff_utc)",
        (run_id,) if run_id is not None else (),
    )


@dataclass(frozen=True, slots=True)
class PerceptionAgentState:
    user_id: str
    bucket_start_seq: int = 0
    active_threshold: int | None = None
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
    dwell_threshold: int = SHORT_DWELL_SECONDS
    deduct_short: bool = True


class PerceptionAgentStore:
    """独立维护感知 Agent 的消费水位与积分桶，不读写 dispatch_jobs。"""

    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def before_trigger(self, user_id: str, occurred_at: datetime) -> bool:
        return self._store._connection.execute(
            "SELECT 1 FROM perception_agent_state WHERE user_id=? AND trigger_cutoff_utc>?",
            (user_id, timestamp_text(occurred_at).removesuffix("Z")),
        ).fetchone() is not None

    def get_state(self, user_id: str) -> PerceptionAgentState:
        self._store._ensure_open()
        row = self._store._connection.execute(
            "SELECT user_id,bucket_start_seq,processed_seq,scored_seq,bucket_score,urgent_pending,"
            "pending_since,last_run_at,active_threshold FROM perception_agent_state "
            "WHERE user_id=?",
            (user_id,),
        ).fetchone()
        if row is None:
            return PerceptionAgentState(user_id=user_id)
        return PerceptionAgentState(
            user_id=str(row["user_id"]),
            bucket_start_seq=int(row["bucket_start_seq"]),
            active_threshold=row["active_threshold"],
            processed_seq=int(row["processed_seq"]),
            scored_seq=int(row["scored_seq"]),
            bucket_score=int(row["bucket_score"]),
            urgent_pending=bool(row["urgent_pending"]),
            pending_since=float(row["pending_since"]) if row["pending_since"] is not None else None,
            last_run_at=float(row["last_run_at"]) if row["last_run_at"] is not None else None,
        )

    async def refresh_bucket(
        self,
        user_id: str,
        *,
        routine_batch_cap: int = ROUTINE_BATCH_CAP,
        threshold: int = BUCKET_THRESHOLD,
        owner_id: str | None = None,
    ) -> PerceptionAgentState:
        """扫描 scored_seq 之后的新活动计入积分桶，并记录每条活动的实际入桶分。"""
        current = self.get_state(user_id)
        # Keep the trigger and page boundary stable until all pages commit, including retries.
        if current.active_threshold is not None:
            return current
        target = self._store._connection.execute(
            "SELECT MAX(seq) FROM activity_items WHERE user_id=?", (user_id,)
        ).fetchone()[0] or current.scored_seq
        cursor = current.scored_seq
        above_threshold = current.bucket_score >= threshold
        if target <= cursor and above_threshold == (current.pending_since is not None):
            return current
        routine = urgent = 0
        routine_budget = routine_batch_cap
        credits: list[tuple[int, int | None, int]] = []
        while cursor < target:
            rows = self._activity_rows(user_id, cursor, target, _SCAN_PAGE_SIZE)
            for row in rows:
                seq = int(row["seq"])
                raw_points = int(row["raw_points"]) if row["canonical_change"] else 0
                is_urgent = bool(row["is_urgent"]) and raw_points > 0
                if raw_points <= 0:
                    credited = 0
                elif is_urgent:
                    credited = raw_points
                    urgent += credited
                else:
                    credited = min(raw_points, routine_budget)
                    routine_budget -= credited
                    routine += credited
                applied_cap = routine_batch_cap if credited < raw_points else None
                credits.append((credited, applied_cap, seq))
            cursor = int(rows[-1]["seq"])
            if cursor < target:
                await asyncio.sleep(0)
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            latest = self.get_state(user_id)
            if latest != current:
                # Another scan/consumer already advanced the bucket. The next poll can retry.
                return latest
            if credits:
                self._store._connection.executemany(
                    "UPDATE activity_projections SET credited_points=?,applied_batch_cap=? "
                    "WHERE activity_seq=?",
                    credits,
                )
            new_score = current.bucket_score + routine + urgent
            new_urgent = current.urgent_pending or urgent > 0
            now_ts = self._store._now().timestamp()
            pending_since = current.pending_since if above_threshold else None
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
            "SELECT i.seq,i.canonical_change,COALESCE(p.raw_points,0) AS raw_points,"
            "COALESCE(p.is_urgent,0) AS is_urgent "
            "FROM activity_items i LEFT JOIN activity_projections p ON p.activity_seq=i.seq "
            "WHERE i.user_id=? AND i.seq>? AND i.seq<=? ORDER BY i.seq LIMIT ?",
            (user_id, after_seq, through_seq, limit),
        ).fetchall()

    def threshold_anchor(self, state: PerceptionAgentState, threshold: int) -> int | None:
        """Find the first activity whose persisted credit filled this bucket."""
        if state.bucket_score < threshold:
            return None
        remaining = threshold
        for seq, credit in self._store._connection.execute(
            "SELECT i.seq,p.credited_points FROM activity_items i "
            "JOIN activity_projections p ON p.activity_seq=i.seq "
            "WHERE i.user_id=? AND i.seq>? AND i.seq<=? AND p.credited_points>0 ORDER BY i.seq",
            (state.user_id, state.bucket_start_seq, state.scored_seq),
        ):
            remaining -= credit
            if remaining <= 0:
                return int(seq)
        return None

    def pending_page(
        self,
        user_id: str,
        *,
        after_seq: int,
        through_seq: int,
        limit: int = 120,
    ) -> tuple[int, tuple[IndexedActivity, ...]]:
        """Page by receipt count across dates, then order each page by event time."""
        self._store._ensure_open()
        rows = self._store._connection.execute(
            "SELECT i.seq,i.data,p.perception_line,p.dwell_threshold,p.deduct_short "
            "FROM activity_items i "
            "JOIN activity_projections p ON p.activity_seq=i.seq "
            "WHERE i.user_id=? AND i.seq>? AND i.seq<=? AND i.canonical_change "
            "AND p.perception_line!='' ORDER BY i.seq LIMIT ?",
            (user_id, after_seq, through_seq, self._store._limit(limit)),
        ).fetchall()
        if not rows:
            return through_seq, ()

        selected: list[IndexedActivity] = []
        for row in rows:
            item = ActivityItem.model_validate_json(row["data"])
            selected.append(IndexedActivity(
                row["seq"], item, row["perception_line"],
                SHORT_DWELL_SECONDS if row["dwell_threshold"] is None else row["dwell_threshold"],
                bool(row["deduct_short"]),
            ))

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

    def finish_publication(
        self, user: str, run_id: int, owner_id: str | None, *, error: str | None = None,
        board_hash: str | None = None,
    ) -> None:
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            removed = self._store._connection.execute(
                "DELETE FROM perception_daily_publications WHERE user_id=? AND run_id=?",
                (user, run_id),
            ).rowcount
            if (
                removed
                and error is None
                and board_hash is not None
                and self._store.support.active(user)
                and self._store.support.cfg.allow_perception
                and self._store.support.state(user)["board_hash"] != board_hash
            ):
                self._store._connection.execute(
                    "UPDATE support_state SET board_hash=? WHERE user_id=?", (board_hash,user)
                )
                self._store.support.signal(
                    user,
                    None,
                    "board.published",
                    f"board:{run_id}",
                    self._store.now_utc().timestamp(),
                )
            if removed and error is not None:
                # Keep the transcript and committed activity cursor. Replaying the
                # batch could repeat tools whose side effects have already landed.
                self._store._connection.execute(
                    "UPDATE agent_runs SET status='failed',error=? "
                    "WHERE id=? AND user_id=? AND agent='perception' AND status='completed'",
                    (error, run_id, user),
                )

    def track_page(
        self,
        user_id: str,
        *,
        after_seq: int,
        through_seq: int,
        bucket_score: int | None = None,
        threshold: int | None = None,
        anchor_seq: int | None = None,
        is_continuation: bool = False,
        owner_id: str | None = None,
    ) -> AbstractContextManager["AgentRun"]:
        """Commit this cursor together with the successful run, trigger snapshot, and receipts."""

        def record_trigger(run_id: int) -> None:
            if bucket_score is not None and threshold is not None:
                self._store._connection.execute(
                    "UPDATE perception_agent_state SET active_threshold=? WHERE user_id=? "
                    "AND active_threshold IS NULL",
                    (threshold, user_id),
                )
                self._store._connection.execute(
                    "INSERT INTO perception_run_triggers("
                    "run_id,bucket_score,threshold,is_continuation,after_seq,through_seq,anchor_seq"
                    ") VALUES(?,?,?,?,?,?,?)",
                    (run_id, bucket_score, threshold, int(is_continuation),
                     after_seq, through_seq, anchor_seq),
                )
                update_trigger_cutoffs(self._store._connection, run_id=run_id)

        return self._store.agent_runs.track(
            user_id,
            "perception",
            "activity",
            batch_key=str(after_seq),
            owner_id=owner_id,
            on_created=record_trigger,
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
            "UPDATE perception_agent_state SET bucket_start_seq=scored_seq,active_threshold=NULL,"
            "bucket_score=0,urgent_pending=0,"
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
        """供感知和记忆 Agent 按时间窗或关键词检索独立的原始感知活动明细。"""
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
            if item.event_type == AUDIO_RECORDING_STATE_KEY:
                line = timeline_line(item, zone=zone)
            else:
                source = (
                    self._store.get_event(item.source_event_ids[0])
                    if item.event_type == "desktop.visual" and isinstance(item.content, str)
                    else None
                )
                line = perception_line(item, source, zone=zone)
            if not line.strip():
                continue
            stamp = item.occurred_at.astimezone(zone).strftime("%Y-%m-%d %H:%M:%S")
            results.append(
                IndexedActivity(seq=seq, item=item, line=f"[{stamp} | {item.device_id}] {line}")
            )
        return tuple(results)
