"""每个账号的记忆整理计划和对话游标。"""

import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from purin.events.storage import profiles

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


@dataclass(frozen=True)
class MemorySchedule:
    interval_days: int
    local_time: str
    next_date: date
    zone: ZoneInfo

    @property
    def next_run_at(self) -> datetime:
        # Round-trip a skipped DST hour to a real instant. At a repeated hour use fold=0.
        wall = datetime.combine(self.next_date, time.fromisoformat(self.local_time), self.zone)
        return wall.astimezone(UTC).astimezone(self.zone)


_REVIEW_KEY = "reviewed-content-v1"


class MemoryStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def reviewed_diaries(self, user_id: str) -> set[str]:
        row = self._store._connection.execute(
            "SELECT manifest FROM memory_diary_finalizations WHERE user_id=? AND batch_key=?",
            (user_id, _REVIEW_KEY),
        ).fetchone()
        return set(json.loads(row[0])) if row else set()

    def record_review(self, user_id: str, versions: set[str]) -> None:
        """Persist progress with the successful maintenance run, never inside a diary."""
        if versions:
            merged = self.reviewed_diaries(user_id) | versions
            self._store._connection.execute(
                "INSERT OR REPLACE INTO memory_diary_finalizations VALUES(?,?,?)",
                (user_id, _REVIEW_KEY, json.dumps(sorted(merged))),
            )

    def stage_diaries(self, user_id: str, key: str, manifest: str) -> None:
        """Called inside the successful maintenance attempt's completion transaction."""
        self._store._connection.execute(
            "INSERT INTO memory_diary_finalizations VALUES(?,?,?)", (user_id, key, manifest)
        )

    def diary_finalizations(self, user_id: str) -> list[tuple[str, str]]:
        return [(row[0], row[1]) for row in self._store._connection.execute(
            "SELECT batch_key,manifest FROM memory_diary_finalizations WHERE user_id=? "
            "AND batch_key!=? ORDER BY batch_key", (user_id, _REVIEW_KEY),
        )]

    def finish_diaries(self, user_id: str, key: str, owner_id: str | None) -> None:
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            self._store._connection.execute(
                "DELETE FROM memory_diary_finalizations WHERE user_id=? AND batch_key=?",
                (user_id, key),
            )

    def consume_dialogue(self, user: str, after: int, through: int) -> None:
        """Claim the input window in the transaction creating its first agent attempt."""
        if self.profile_status(user).cursor != after:
            raise RuntimeError("Memory dialogue cursor has changed")
        self._store._connection.execute(
            "INSERT INTO profile_progress(user_id,cursor) VALUES(?,?) "
            "ON CONFLICT(user_id) DO UPDATE SET cursor=excluded.cursor", (user, through),
        )

    def profile_status(self, user_id: str) -> profiles.ProfileStatus:
        self._store._ensure_open()
        return profiles.status(self._store._connection, user_id, self._store._now())

    def profile_inputs(
        self, user_id: str, *, after: int, through: int, limit: int = 24
    ) -> tuple[profiles.ProfileInput, ...]:
        self._store._ensure_open()
        return profiles.inputs(self._store._connection, user_id, after, through, limit)

    def advance_memory_cursor(
        self, user_id: str, *, after: int, through: int, owner_id: str | None = None
    ) -> bool:
        """Advance only successfully summarized inputs, preserving concurrent new dialogue."""
        if not 0 <= after <= through:
            raise ValueError("Invalid memory cursor range")
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            state = profiles.status(self._store._connection, user_id, self._store._now())
            if state.cursor != after:
                return False
            if (
                through != after
                and not self._store._connection.execute(
                    "SELECT 1 FROM dialogue_entries "
                    "WHERE user_id=? AND seq=? AND event_id IS NOT NULL",
                    (user_id, through),
                ).fetchone()
            ):
                raise ValueError("Memory cursor must end on this user's dialogue input")
            self._store._connection.execute(
                "INSERT INTO profile_progress(user_id,cursor) VALUES(?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET cursor=excluded.cursor",
                (user_id, through),
            )
            return True

    def _schedule_row(self, user_id: str) -> sqlite3.Row | None:
        row: sqlite3.Row | None = self._store._connection.execute(
            "SELECT interval_days,local_time,next_date,timezone FROM memory_schedules "
            "WHERE user_id=?",
            (user_id,),
        ).fetchone()
        return row

    def schedule(self, user_id: str) -> MemorySchedule:
        row = self._schedule_row(user_id)
        if row is None:
            return self.set_schedule(user_id)
        return MemorySchedule(
            row["interval_days"],
            row["local_time"],
            date.fromisoformat(row["next_date"]),
            ZoneInfo(row["timezone"] or self._store.timezone),
        )

    def set_schedule(
        self,
        user_id: str,
        interval_days: int | None = None,
        local_time: str | None = None,
        timezone: str | None = None,
    ) -> MemorySchedule:
        if interval_days is not None and (
            type(interval_days) is not int or not 1 <= interval_days <= 3650
        ):
            raise ValueError("Interval must be between 1 and 3650 days")
        if local_time is not None and not re.fullmatch(
            r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", local_time
        ):
            raise ValueError("Expected HH:MM")
        with self._store._transaction():
            row = self._schedule_row(user_id)
            if interval_days is None:
                interval_days = int(row["interval_days"]) if row else 1
            if local_time is None:
                local_time = str(row["local_time"]) if row else "03:00"
            if timezone is None and row:
                timezone = row["timezone"]
            default_zone = self._store.timezone
            try:
                zone = ZoneInfo(default_zone if timezone is None else timezone)
            except (ZoneInfoNotFoundError, ValueError) as exc:
                raise ValueError("Expected an IANA timezone") from exc
            if row and (
                row["interval_days"],
                row["local_time"],
                row["timezone"] or default_zone,
            ) == (interval_days, local_time, zone.key):
                day = date.fromisoformat(row["next_date"])
            else:
                now = self._store.now_utc()
                day = now.astimezone(zone).date()
                if MemorySchedule(interval_days, local_time, day, zone).next_run_at < now:
                    day += timedelta(days=1)
            self._store._connection.execute(
                "INSERT INTO memory_schedules(user_id,interval_days,local_time,next_date,timezone) "
                "VALUES(?,?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET "
                "interval_days=excluded.interval_days, local_time=excluded.local_time, "
                "next_date=excluded.next_date, timezone=excluded.timezone",
                (user_id, interval_days, local_time, day.isoformat(), timezone),
            )
            return MemorySchedule(interval_days, local_time, day, zone)

    def finish_schedule(
        self, user_id: str, plan: MemorySchedule, owner_id: str | None,
        *, through: datetime | None = None,
    ) -> None:
        now = through or self._store.now_utc()
        elapsed = (now.astimezone(plan.zone).date() - plan.next_date).days
        interval = timedelta(days=plan.interval_days)
        day = plan.next_date + max(1, elapsed // plan.interval_days) * interval
        if MemorySchedule(plan.interval_days, plan.local_time, day, plan.zone).next_run_at <= now:
            day += interval
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            # Do not overwrite a new plan saved while the model was running.
            self._store._connection.execute(
                "UPDATE memory_schedules SET next_date=? WHERE user_id=? AND interval_days=? "
                "AND local_time=? AND next_date=? AND coalesce(timezone,?)=?",
                (
                    day.isoformat(),
                    user_id,
                    plan.interval_days,
                    plan.local_time,
                    plan.next_date.isoformat(),
                    self._store.timezone,
                    plan.zone.key,
                ),
            )
