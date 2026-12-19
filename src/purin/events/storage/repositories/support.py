"""User-scoped support signals and work. Mutators use the caller's transaction."""

import sqlite3
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from purin.events.core.activity import ActivityItem
from purin.events.core.support import (
    CATALOG,
    PatrolSchedule,
    Rule,
    enabled_catalog,
    next_due,
    sources,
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
        from purin.events.storage.repositories.support_handoffs import Handoffs
        from purin.events.storage.repositories.support_rules import RuleEngine

        self.store = store
        self.db = store._connection
        self.zone = ZoneInfo(store.timezone)
        self.users: set[str] = set()
        self.cfg: SupportAgentSettings
        self.catalog: dict[str, dict[str, str]] = {}
        self.rules = RuleEngine(self)
        self.handoffs = Handoffs(self)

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
        if not active:
            return
        with self.store._transaction():
            for u in active:
                old = self.one("SELECT * FROM support_state WHERE user_id=?", u)
                config = (
                    encode_json(
                        [
                            cfg.mode,
                            self.zone.key,
                            sorted(self.catalog),
                            cfg.allow_web,
                            sorted(cfg.handoff_wake_policies),
                        ]
                    )
                    if u in self.users
                    else ""
                )
                if old and old["config"] == config:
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
                    self.reset_timers(u)

    def reset_timers(self, u: str) -> None:
        for row in self.rows(
            "SELECT id,spec FROM support_rules WHERE user_id=? "
            "AND status IN ('active','observing')",
            u,
        ):
            spec = Rule.model_validate_json(row["spec"])
            if u not in self.users or not sources(spec) <= self.catalog.keys():
                self.db.execute(
                    "UPDATE support_rules SET status='paused',"
                    "paused_by='system',next_due=NULL WHERE id=?",
                    (row["id"],),
                )
            else:
                self.db.execute(
                    "UPDATE support_rules SET next_due=? WHERE id=?",
                    (next_due(spec, self.store.now_utc(), self.zone), row["id"]),
                )

    def state(self, u: str) -> sqlite3.Row:
        return self.fetch("SELECT * FROM support_state WHERE user_id=?", u)

    def active(self, u: str) -> bool:
        return u in self.users and not self.state(u)["paused"]

    def patrol(self, u: str) -> PatrolSchedule:
        raw = self.state(u)["patrol"]
        return PatrolSchedule.model_validate_json(raw) if raw else PatrolSchedule()

    def format_patrol(self, u: str) -> str:
        schedule = self.patrol(u)
        times = "、".join(schedule.times)
        if schedule.weekdays == [1, 2, 3, 4, 5, 6, 7]:
            day_label = "每天"
        elif schedule.weekdays == [1, 2, 3, 4, 5]:
            day_label = "周一至周五"
        elif schedule.weekdays == [6, 7]:
            day_label = "周六至周日"
        else:
            day_label = "周" + "、".join("一二三四五六日"[d - 1] for d in schedule.weekdays)
        return f"{day_label} {times}"

    def set_patrol(
        self,
        u: str,
        room: str,
        batch: str,
        schedule: PatrolSchedule,
        reason: str,
        *,
        actor: str = "agent",
    ) -> None:
        raw = "" if schedule == PatrolSchedule() else encode_json(schedule.model_dump())
        current = self.state(u)
        last_review = max(current["last_review"] or 0, self.now())
        self.db.execute(
            "UPDATE support_state SET patrol=?,last_review=? WHERE user_id=?",
            (raw, last_review, u),
        )
        self.action(
            u,
            room,
            "",
            batch,
            "patrol" if actor == "agent" else "user",
            f"定时巡检改为 {self.format_patrol(u)} · {reason}",
        )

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

    def budget_exhausted(self, u: str, estimated: int) -> bool:
        limit = self.cfg.max_input_tokens_per_day
        return self.count(u, "requests") >= self.cfg.max_model_requests_per_day or (
            limit is not None and self.count(u, "input_tokens") + estimated > limit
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
        if not self.active(u) or occurred > self.now() + 300 or (until and until <= self.now()):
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

    def completed(self, run: str, failed: bool = False, *, silent: bool = False) -> None:
        if not self.users:
            return
        if not failed:
            row = self.one(
                "SELECT user_id,conversation_id,event_id FROM dispatch_jobs "
                "WHERE input_run_id=? AND layer='conversation' ORDER BY seq DESC LIMIT 1",
                run,
            )
            if row:
                self.signal(row[0], row[1], "conversation.settled", "event:" + row[2], self.now())
        for h in self.rows(
            "SELECT * FROM support_handoffs WHERE input_run=? OR selected_run=?", run, run
        ):
            self.handoffs.record(h, "runtime", run, "failed" if failed else "completed")
            if silent and not self.one("SELECT 1 FROM outputs WHERE job_id=?", run):
                self.handoffs.record(h, "runtime", run, "silent")
            if not self.one(
                "SELECT 1 FROM support_feedback WHERE "
                "support_id=? AND source='main' AND ref LIKE ?",
                h["id"],
                run + "/%",
            ):
                self.handoffs.record(h, "runtime", run, "unclassified")

    def enqueue(
        self,
        u: str,
        room: str,
        kind: str,
        reason: str,
        ready: float,
        expires: float,
        focus: str = "",
    ) -> str | None:
        if not room or self.cfg.mode == "observe" or not self.active(u):
            return None
        cached = self.one(
            "SELECT * FROM support_candidates WHERE user_id=? AND room=? AND focus_id=? "
            "AND state='pending' AND expires>? AND attempts=0 AND kind=?",
            u,
            room,
            focus,
            self.now(),
            kind,
        )
        if cached:
            self.db.execute(
                "UPDATE support_candidates SET ready=?,expires=?,reason=? WHERE id=?",
                (
                    min(ready, cached["ready"]),
                    min(expires, cached["expires"]),
                    redact(reason)[:1000],
                    cached["id"],
                ),
            )
            return str(cached["id"])
        key = uid("batch")
        self.db.execute(
            "INSERT INTO support_candidates(id,user_id,"
            "room,focus_id,kind,ready,expires,state,reason)"
            " VALUES(?,?,?,?,?,?,?,'pending',?)",
            (key, u, room, focus, kind, ready, expires, redact(reason)[:1000]),
        )
        return key

    def focus(self, u: str, room: str, fid: str) -> sqlite3.Row:
        return self.fetch(
            "SELECT * FROM support_focus WHERE user_id=? AND room=? AND id=?", u, room, fid
        )

    def preferences(self, f: sqlite3.Row) -> list[sqlite3.Row]:
        return self.rows(
            "SELECT * FROM support_preferences WHERE user_id=? AND room=? AND target IN (?,?,?)",
            f["user_id"],
            f["room"],
            f["id"],
            "category:" + f["category"],
            "target:" + f["target"],
        )

    def available(self, f: sqlite3.Row) -> bool:
        return bool(
            f["status"] == "active"
            and f["expires"] > self.now()
            and self.active(f["user_id"])
            and not any(
                p["blocked"] or (p["snooze"] or 0) > self.now() for p in self.preferences(f)
            )
        )

    def cancel(self, u: str, fid: str | None = None) -> None:
        args = (u, fid, fid)
        self.db.execute(
            "UPDATE support_candidates SET state='cancelled' WHERE user_id=? "
            "AND (? IS NULL OR focus_id=?) AND state IN ('pending','running')",
            args,
        )
        self.db.execute(
            "UPDATE support_handoffs SET state='cancelled' WHERE user_id=? "
            "AND (? IS NULL OR focus_id=?) AND state IN ('pending','queued','admitted','selected')",
            args,
        )
        self.db.execute(
            "UPDATE dispatch_jobs SET status='expired' WHERE status='queued' AND job_id IN "
            "(SELECT job_id FROM support_handoffs WHERE user_id=? AND state='cancelled')",
            (u,),
        )
        self.handoffs.revoke(u)
        if fid is None:
            self.db.execute(
                "UPDATE support_state SET cursor_seq=(SELECT coalesce(max(seq),0) "
                "FROM support_signals WHERE user_id=?) WHERE user_id=?",
                (u, u),
            )
        self.db.execute(
            "UPDATE support_state SET policy_epoch=policy_epoch+1 WHERE user_id=?", (u,)
        )

    def change_published_focus(
        self, u: str, room: str, key: str, version: int, action: str
    ) -> None:
        with self.store._transaction():
            status = "active" if action == "resume" else "paused"
            fid = self.store.for_you.change_followup(u, room, key, version, status)
            if fid is None:
                return
            if not self.active(u):
                raise LookupError
            f = self.focus(u, room, fid)
            if f["expires"] <= self.now() or f["status"] not in ("active", "paused"):
                raise LookupError
            self.change_focus(u, fid, status, "user")

    def refresh_inbox_blocks(self, u: str, room: str, target: str) -> None:
        # A user can block both a category and a specific target at the same time.
        for f in self.rows(
            "SELECT * FROM support_focus WHERE user_id=? AND room=? "
            "AND ? IN (id,'category:'||category,'target:'||target)",
            u,
            room,
            target,
        ):
            blocked = any(p["blocked"] for p in self.preferences(f))
            self.store.for_you.set_blocked(u, room, f["id"], blocked)

    def change_focus(self, u: str, fid: str, status: str, actor: str) -> None:
        f = self.fetch("SELECT * FROM support_focus WHERE user_id=? AND id=?", u, fid)
        if status == "active" and (f["status"] != "paused" or f["expires"] <= self.now()):
            raise ValueError("事项已关闭或失效")
        if actor != "user" and f["paused_by"] == "user":
            raise ValueError("USER_LOCKED")
        self.db.execute(
            "UPDATE support_focus SET status=?,paused_by=?,updated=?,version=version+1 WHERE id=?",
            (status, actor if status != "active" else None, self.now(), fid),
        )
        self.store.for_you.set_followup_status(u, f["room"], fid, status)
        if status != "active":
            self.cancel(u, fid)
            if status == "closed":
                self.db.execute(
                    "UPDATE support_rules SET status='retired',paused_by=? WHERE focus_id=?",
                    (actor, fid),
                )
        if actor == "user":
            self.action(u, f["room"], fid, fid, "user", status + " · " + f["goal"])
            if status == "active":
                self.db.execute(
                    "UPDATE support_state SET policy_epoch=policy_epoch+1 WHERE user_id=?", (u,)
                )
        self.dirty(u, "support/focus.md")

    def dirty(self, u: str, path: str, content: str | None = None) -> None:
        self.db.execute(
            "INSERT INTO support_publications(user_id,path,generation,content) "
            "VALUES(?,?,1,?) ON CONFLICT(user_id,path) DO UPDATE SET generation=generation+1,"
            "content=excluded.content,error=NULL",
            (u, path, content),
        )

    def action(
        self,
        u: str,
        room: str,
        fid: str,
        batch: str,
        kind: str,
        summary: str,
        key: str | None = None,
    ) -> None:
        self.db.execute(
            "INSERT INTO support_actions VALUES(?,?,?,?,?,?,?,?)",
            (key or uid("act"), u, room, fid, batch, kind, self.now(), redact(summary)[:1500]),
        )
        self.dirty(u, f"support/history/{self.day(self.now())}.md")

    def inspect(self, u: str) -> dict[str, Any]:
        state = dict(self.state(u))
        state.pop("config")
        patrol = self.patrol(u)
        result: dict[str, Any] = {
            "state": state,
            "mode": self.cfg.mode,
            "timezone": self.zone.key,
            "signals": self.catalog,
            "patrol": patrol.model_dump(),
            "patrol_summary": self.format_patrol(u),
            "patrol_custom": patrol != PatrolSchedule(),
        }
        for key, sql in {
            "focus": "SELECT * FROM support_focus WHERE user_id=? ORDER BY updated DESC",
            "rules": "SELECT * FROM support_rules WHERE user_id=? ORDER BY effective DESC",
            "versions": "SELECT * FROM support_rule_versions WHERE user_id=? ORDER BY changed DESC",
            "handoffs": (
                "SELECT id,focus_id,state,created,expires,input_run FROM "
                "support_handoffs WHERE user_id=? ORDER BY created DESC"
            ),
            "preferences": (
                "SELECT rowid,* FROM support_preferences WHERE user_id=? ORDER BY rowid DESC"
            ),
            "feedback": "SELECT * FROM support_feedback WHERE user_id=? ORDER BY seq DESC",
            "actions": "SELECT * FROM support_actions WHERE user_id=? ORDER BY created DESC",
            "hits": "SELECT * FROM support_hits WHERE user_id=? ORDER BY created DESC",
            "stats": "SELECT * FROM support_daily_stats WHERE user_id=? ORDER BY day DESC",
            "queue": (
                "SELECT * FROM support_candidates WHERE user_id=? "
                "AND state IN ('pending','running') ORDER BY ready"
            ),
        }.items():
            result[key] = [dict(r) for r in self.rows(sql + " LIMIT 100", u)]
        return result
