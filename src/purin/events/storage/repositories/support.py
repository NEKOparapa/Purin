"""Account-scoped support timers, receipts and work. Mutators use the caller's transaction."""

import sqlite3
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

from purin.events.core.schedule import next_slot
from purin.events.storage.codec import encode_json
from purin.memory.security import redact

if TYPE_CHECKING:
    from purin.config.models import SupportAgentSettings
    from purin.events.storage.sqlite import SQLiteStore


def uid(prefix: str) -> str:
    return prefix + "_" + uuid4().hex


def instant(t: float) -> datetime:
    return datetime.fromtimestamp(t, UTC)


class SupportStore:
    def __init__(self, store: "SQLiteStore"):
        self.store = store
        self.db = store._connection
        self.zone = ZoneInfo(store.timezone)
        self.users: set[str] = set()
        self.cfg: SupportAgentSettings

    def one(self, sql: str, *args: Any) -> sqlite3.Row | None:
        row: sqlite3.Row | None = self.db.execute(sql, args).fetchone()
        return row

    def fetch(self, sql: str, *args: Any) -> sqlite3.Row:
        row = self.one(sql, *args)
        if row is None:
            raise LookupError("OUT_OF_SCOPE")
        return row

    def rows(self, sql: str, *args: Any) -> list[sqlite3.Row]:
        return list(self.db.execute(sql, args))

    def now(self) -> float:
        return self.store.now_utc().timestamp()

    def configure(self, cfg: "SupportAgentSettings", users: set[str]) -> None:
        self.cfg = cfg
        self.users = users if cfg.enabled else set()
        active = self.users.union(
            row[0] for row in self.rows("SELECT user_id FROM support_state WHERE config!=''")
        )
        policy = encode_json(
            [cfg.mode, self.zone.key, cfg.allow_perception, cfg.allow_location, cfg.allow_web]
        )
        times = encode_json(cfg.wake_times)
        now = self.now()
        with self.store._transaction():
            self.db.execute("UPDATE support_state SET blocked=NULL WHERE blocked='daily_budget'")
            for u in active:
                old = self.one("SELECT * FROM support_state WHERE user_id=?", u)
                config = policy if u in self.users else ""
                if old and old["config"] != config:
                    self.cancel(u)
                elif old:
                    if old["wake_times"] == times:
                        continue
                    self.db.execute(
                        "UPDATE support_candidates SET state='cancelled' "
                        "WHERE user_id=? AND kind='timer' AND state='pending'", (u,)
                    )
                # Enabling during a scheduled minute may still claim that occurrence.
                wake = None
                if config and cfg.mode != "observe":
                    wake = self._next_wake(now, include_current_minute=True)
                self.db.execute(
                    "INSERT INTO support_state(user_id,config,wake_times,next_wake) "
                    "VALUES(?,?,?,?) "
                    "ON CONFLICT(user_id) DO UPDATE SET config=excluded.config, "
                    "wake_times=excluded.wake_times,next_wake=excluded.next_wake",
                    (u, config, times, wake),
                )

    def _next_wake(self, now: float, *, include_current_minute: bool = False) -> float:
        # next_slot excludes the lower bound.
        after = instant(now - now % 60 - 1 if include_current_minute else now)
        return min(
            next_slot(clock, None, after, self.zone).timestamp()
            for clock in self.cfg.wake_times
        )

    def state(self, u: str) -> sqlite3.Row:
        return self.fetch("SELECT * FROM support_state WHERE user_id=?", u)

    def active(self, u: str) -> bool:
        return u in self.users and not self.state(u)["paused"]

    def day(self, at: float) -> str:
        return instant(at).astimezone(self.zone).date().isoformat()

    def bump(self, u: str, metric: str, rid: str = "", rev: int = 0, n: int = 1) -> None:
        self.db.execute(
            "INSERT INTO support_daily_stats VALUES(?,?,?,?,?,?) "
            "ON CONFLICT DO UPDATE SET n=n+excluded.n",
            (u, self.day(self.now()), rid, rev, metric, n),
        )

    def count(self, u: str, metric: str) -> int:
        return int(
            self.fetch(
                "SELECT coalesce(sum(n),0) FROM support_daily_stats "
                "WHERE user_id=? AND day=? AND metric=? AND rule_id=''",
                u,
                self.day(self.now()),
                metric,
            )[0]
        )

    def receipt_rooms(self, u: str) -> set[str]:
        return {
            row["room"]
            for row in self.rows(
                "SELECT DISTINCT json_extract(t.content,'$.conversation_id') AS room "
                "FROM agent_tool_receipts t JOIN agent_runs o ON o.id=t.origin_run_id "
                "WHERE o.user_id=? AND o.agent='support' AND t.delivered_to IS NULL",
                u,
            )
        }

    def scan(self, u: str) -> None:
        if self.cfg.mode == "observe" or not self.active(u):
            return
        now = self.now()
        rooms = self.store.user_conversation_ids(u)
        due = self.state(u)["next_wake"]
        if due is not None and due <= now:
            if now - due >= 60:
                due = self._next_wake(now, include_current_minute=True)
            following = self._next_wake(now)
            # Advance and enqueue in the scheduler's transaction. Do not replay missed days.
            self.db.execute("UPDATE support_state SET next_wake=? WHERE user_id=?", (following, u))
            if rooms and due <= now:
                room = "main" if "main" in rooms else rooms[0]
                clock = instant(due).astimezone(self.zone).strftime("%H:%M")
                self.enqueue(u, room, "timer", f"每日 {clock} 定时唤醒", due, following)

        # A receipt wake is a notification, not a second owner of the results.
        # Reuse a running or retrying wake, even after its initial attempt.
        needed = self.receipt_rooms(u).intersection(rooms)
        for wake in self.rows(
            "SELECT id,room,state FROM support_candidates WHERE user_id=? AND kind='receipt' "
            "AND (state='running' OR (state='pending' AND expires>?)) "
            "ORDER BY state='running' DESC, attempts DESC, rowid",
            u,
            now,
        ):
            room = wake["room"]
            if room in needed:
                needed.remove(room)
            elif wake["state"] == "pending":
                self.db.execute(
                    "UPDATE support_candidates SET state='cancelled' WHERE id=?", (wake["id"],)
                )
        for target in sorted(needed):
            self.enqueue(u, target, "receipt", "工具或设备执行回执已到达", now, now + 86400)

    def enqueue(
        self,
        u: str,
        room: str,
        kind: Literal["schedule", "receipt", "timer"],
        reason: str,
        ready: float,
        expires: float,
    ) -> str | None:
        if not room or self.cfg.mode == "observe" or not self.active(u):
            return None
        reason = redact(reason)[:1000]
        key = uid("batch")
        self.db.execute(
            "INSERT INTO support_candidates(id,user_id,"
            "room,kind,ready,expires,state,reason)"
            " VALUES(?,?,?,?,?,?,'pending',?)",
            (key, u, room, kind, ready, expires, reason),
        )
        return key

    def cancel(self, u: str) -> None:
        self.db.execute(
            "UPDATE support_candidates SET state='cancelled' WHERE user_id=? "
            "AND state IN ('pending','running')",
            (u,),
        )
        self.db.execute(
            "UPDATE dispatch_jobs SET status='expired' WHERE status='queued' AND job_id IN "
            "(SELECT candidate FROM schedule_runs WHERE user_id=? AND candidate IS NOT NULL)",
            (u,),
        )
        self.db.execute(
            "UPDATE support_state SET policy_epoch=policy_epoch+1 WHERE user_id=?", (u,)
        )
