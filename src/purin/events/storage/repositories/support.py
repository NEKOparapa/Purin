"""User-scoped support signals and work. Mutators use the caller's transaction."""

import sqlite3
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from purin.events.core.activity import ActivityItem
from purin.events.core.support import (
    CATALOG,
    enabled_catalog,
)
from purin.events.storage.codec import encode_json
from purin.memory.security import contains_secret, redact

if TYPE_CHECKING:
    from purin.config.models import SupportAgentSettings
    from purin.events.storage.sqlite import SQLiteStore


def uid(prefix: str) -> str:
    return prefix + "_" + uuid4().hex


def instant(t: float) -> datetime:
    return datetime.fromtimestamp(t, UTC)


class SupportStore:
    def __init__(self, store: "SQLiteStore"):
        from purin.events.storage.repositories.support_discovery import Discovery

        self.store = store
        self.db = store._connection
        self.zone = ZoneInfo(store.timezone)
        self.users: set[str] = set()
        self.cfg: SupportAgentSettings
        self.catalog: dict[str, dict[str, str]] = {}
        self.discovery = Discovery(self)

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
        self.catalog = enabled_catalog(cfg.allow_perception, cfg.allow_location)
        active = set(self.users)
        for row in self.rows("SELECT user_id FROM support_state WHERE config!=''"):
            active.add(row[0])

        def policy(sources: list[str]) -> str:
            return encode_json(
                [
                    cfg.mode,
                    self.zone.key,
                    sorted(sources),
                    cfg.allow_web,
                ]
            )

        current = policy(list(self.catalog))
        legacy = policy([*self.catalog, "schedule.due"])
        with self.store._transaction():
            self.db.execute("UPDATE support_state SET blocked=NULL WHERE blocked='daily_budget'")
            for u in active:
                old = self.one("SELECT * FROM support_state WHERE user_id=?", u)
                config = current if u in self.users else ""
                if old and old["config"] == config:
                    continue
                if old and config and old["config"] == legacy:
                    # Removing the schedule source alone does not change discovery permissions.
                    self.db.execute(
                        "UPDATE support_state SET config=? WHERE user_id=?", (config, u)
                    )
                    continue
                self.db.execute(
                    "INSERT INTO support_state(user_id,config,coverage) VALUES(?,?,?) "
                    "ON CONFLICT(user_id) DO UPDATE SET "
                    "config=excluded.config,coverage=excluded.coverage,"
                    "policy_epoch=policy_epoch+1,last_review=0",
                    (u, config, self.now()),
                )
                if old:
                    self.cancel(u)
                    self.db.execute("DELETE FROM support_signals WHERE user_id=?", (u,))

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

    def signal(
        self,
        u: str,
        room: str | None,
        name: str,
        ref: str,
        occurred: float,
        fields: dict[str, Any] | None = None,
        until: float | None = None,
    ) -> None:
        if (
            name not in self.catalog
            or not self.active(u)
            or occurred > self.now() + 300
            or (until and until <= self.now())
        ):
            return
        self.db.execute(
            "INSERT OR IGNORE INTO support_signals(user_id,room,signal,source_ref,"
            "occurred,known,valid_until,fields) VALUES(?,?,?,?,?,?,?,?)",
            (
                u,
                room or "",
                name,
                ref,
                min(occurred, self.now()),
                self.now(),
                until,
                encode_json(fields or {}),
            ),
        )

    def activity(self, item: ActivityItem, seq: int) -> None:
        if (
            item.user_id not in self.users
            or not self.cfg.allow_perception
            or item.event_type != "state.observed"
            or not isinstance(item.content, dict)
        ):
            return
        key = item.content.get("state_key")
        value = item.content.get("value")
        if (
            key
            not in (
                "reader.progress",
                "mobile.location",
                "mobile.app_usage",
                "desktop.window_span",
                "camera.presence_span",
            )
            or not isinstance(key, str)
            or key not in self.catalog
            or not isinstance(value, dict)
        ):
            return
        if key == "mobile.location" and value.get("kind") not in ("arrival", "departure"):
            return
        fields = {
            k: v
            for k, v in value.items()
            if type(v) is CATALOG[key].get(k)
            and (not isinstance(v, str) or len(v) <= 128 and not contains_secret(v))
        }
        self.signal(
            item.user_id,
            item.conversation_id,
            key,
            f"activity:{seq}",
            item.occurred_at.timestamp(),
            fields,
            item.valid_until.timestamp() if item.valid_until else None,
        )

    def completed(self, run: str) -> None:
        if not self.users:
            return
        row = self.one(
            "SELECT user_id,conversation_id,event_id FROM dispatch_jobs "
            "WHERE input_run_id=? AND layer='conversation' ORDER BY seq DESC LIMIT 1",
            run,
        )
        if row:
            self.signal(row[0], row[1], "conversation.settled", "event:" + row[2], self.now())

    def enqueue(
        self,
        u: str,
        room: str,
        kind: str,
        reason: str,
        ready: float,
        expires: float,
    ) -> str | None:
        if not room or self.cfg.mode == "observe" or not self.active(u):
            return None
        reason = redact(reason)[:1000]
        cached = self.one(
            "SELECT * FROM support_candidates WHERE user_id=? AND room=? "
            "AND state='pending' AND expires>? AND attempts=0 AND kind=? "
            "AND kind!='schedule'",
            u,
            room,
            self.now(),
            kind,
        )
        if cached:
            self.db.execute(
                "UPDATE support_candidates SET ready=?,expires=?,reason=? WHERE id=?",
                (
                    min(ready, cached["ready"]),
                    min(expires, cached["expires"]),
                    reason,
                    cached["id"],
                ),
            )
            return str(cached["id"])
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

    def stage_markdown(self, u: str, path: str, content: str, expected: str | None) -> None:
        self.db.execute(
            "INSERT INTO support_publications(user_id,path,generation,content,hash) "
            "VALUES(?,?,1,?,?) ON CONFLICT(user_id,path) DO UPDATE SET generation=generation+1,"
            "content=excluded.content,hash=excluded.hash,error=NULL",
            (u, path, content, expected),
        )
