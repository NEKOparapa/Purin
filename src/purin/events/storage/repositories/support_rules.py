"""The same predicates and visibility boundaries drive previews and live triggers."""

import json
import sqlite3
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from purin.events.core.support import (
    Count,
    Daily,
    Event,
    Once,
    Rule,
    Signal,
    daily_slots,
    evaluate,
    fingerprint,
    next_due,
    sources,
)
from purin.events.storage.codec import encode_json
from purin.events.storage.repositories.support import instant
from purin.memory.security import validate_content

if TYPE_CHECKING:
    from purin.events.storage.repositories.support import SupportStore


def observation(r: sqlite3.Row) -> Signal:
    return Signal(
        signal=r["signal"],
        fields=json.loads(r["fields"]),
        occurred_at=instant(r["occurred"]),
        known_at=instant(r["known"]),
    )


class RuleEngine:
    def __init__(self, repo: "SupportStore"):
        self.r = repo

    def current(self, u: str, room: str, rid: str) -> sqlite3.Row:
        return self.r.fetch(
            "SELECT r.* FROM support_rules r JOIN support_focus f ON r.focus_id=f.id "
            "WHERE r.user_id=? AND f.room=? AND r.id=?",
            u,
            room,
            rid,
        )

    def history(
        self, u: str, room: str, spec: Rule, t: datetime, seq: int | None
    ) -> tuple[tuple[Signal, ...], datetime | None]:
        r = self.r
        items: list[Signal] = []
        for name in {g.signal for g in spec.guards if isinstance(g, Count)}:
            seconds = max(
                g.window_s for g in spec.guards if isinstance(g, Count) and g.signal == name
            )
            rows = r.rows(
                "SELECT * FROM support_signals WHERE user_id=? AND signal=? AND room IN ('',?) "
                "AND occurred>? AND occurred<=? AND known<=? AND (? IS NULL OR seq<?) LIMIT 2001",
                u,
                name,
                room,
                t.timestamp() - seconds,
                t.timestamp(),
                t.timestamp(),
                seq,
                seq,
            )
            if len(rows) > 2000:
                return (), None
            items.extend(observation(row) for row in rows)
        return tuple(items), instant(r.state(u)["coverage"])

    def preview(
        self,
        u: str,
        room: str,
        spec: Rule,
        rid: str | None,
        version: int | None,
        actor: str = "agent",
    ) -> dict[str, Any]:
        r = self.r
        now = r.store.now_utc()
        raw = spec.model_dump_json()
        validate_content(raw)
        if len(raw.encode()) > 4096:
            raise ValueError("SPEC_TOO_LARGE")
        f = r.focus(u, room, spec.focus_id)
        if not r.available(f):
            raise ValueError("USER_LOCKED")
        if not sources(spec) <= r.catalog.keys():
            raise ValueError("SOURCE_DISABLED")
        if (
            not now < spec.expires_at <= now + timedelta(days=30)
            or spec.expires_at.timestamp() > f["expires"]
        ):
            raise ValueError("EXPIRES_OUT_OF_RANGE")
        if isinstance(spec.on, Daily) and next_due(spec, now, r.zone) is None:
            raise ValueError("NO_SLOT_BEFORE_EXPIRY")
        if isinstance(spec.on, Once) and spec.on.at <= now:
            raise ValueError("PAST_SLOT")
        for selector in [spec.on, *spec.guards]:
            if isinstance(selector, (Event, Count)) and selector.signal == "schedule.due":
                sid = selector.where.get("schedule_id")
                if not sid or not r.one(
                    "SELECT 1 FROM schedules WHERE user_id=? AND conversation_id=? AND id=?",
                    u,
                    room,
                    sid,
                ):
                    raise ValueError("OUT_OF_SCOPE")
        if (rid is None) != (version is None):
            raise ValueError("VERSION_CONFLICT")
        old = None
        if rid:
            old = self.current(u, room, rid)
            if old["paused_by"] == "user" and actor != "user":
                raise ValueError("USER_LOCKED")
            if old["revision"] != version or old["focus_id"] != f["id"]:
                raise ValueError("VERSION_CONFLICT")
            if actor != "user" and old["status"] in ("retired", "spent"):
                raise ValueError("RULE_ENDED")
            if actor != "user" and old["status"] == "active" and r.now() - old["effective"] < 86400:
                raise ValueError("WAIT_BEFORE_REVISION")
        active = r.rows(
            "SELECT * FROM support_rules WHERE user_id=? AND id!=? AND status IN "
            "('active','observing','paused') AND expires>?",
            u,
            rid or "",
            r.now(),
        )
        for row in active:
            if row["fingerprint"] == fingerprint(spec):
                raise ValueError("DUPLICATE " + row["id"])
        if (
            len(active) >= r.cfg.max_rules
            or sum(a["focus_id"] == spec.focus_id for a in active) >= r.cfg.max_rules_per_focus
        ):
            raise ValueError("QUOTA_EXCEEDED")
        start = now - timedelta(days=7)
        samples: list[tuple[datetime, sqlite3.Row | None]] = []
        on = spec.on
        upcoming = []
        if isinstance(on, Event):
            samples = [
                (instant(row["known"]), row)
                for row in r.rows(
                    "SELECT * FROM support_signals WHERE user_id=? AND signal=? AND room IN ('',?) "
                    "AND known>=? AND known<=? ORDER BY seq LIMIT 2001",
                    u,
                    on.signal,
                    room,
                    start.timestamp(),
                    r.now(),
                )
            ]
        elif isinstance(on, Daily):
            samples = [(t, None) for t in daily_slots(on, start, now, r.zone)]
            upcoming = [
                t.isoformat()
                for t in daily_slots(
                    on, now, min(spec.expires_at, now + timedelta(days=30)), r.zone
                )[:3]
                if t < spec.expires_at
            ]
        else:
            upcoming = [on.at.isoformat()]
        last = None
        stats: dict[str, int] = {}
        days: dict[str, int] = {}
        # Read each guard stream once to avoid per-sample SQL.
        evidence: list[tuple[int, Signal]] = []
        truncated = len(samples) > 2000
        for source in {g.signal for g in spec.guards if isinstance(g, Count)}:
            rows = r.rows(
                "SELECT * FROM support_signals WHERE user_id=? AND signal=? AND room IN ('',?) "
                "AND occurred>? ORDER BY seq LIMIT 2001",
                u,
                source,
                room,
                start.timestamp() - 604800,
            )
            truncated |= len(rows) > 2000
            evidence.extend((a["seq"], observation(a)) for a in rows[:2000])
        # A dense stream cannot establish absence from a truncated replay. Bound CPU too.
        truncated |= len(evidence) * len(samples) > 100_000
        if truncated:
            evidence.clear()
        coverage = instant(r.state(u)["coverage"])
        for t, event in samples[:2000]:
            result = evaluate(
                spec,
                t,
                zone=r.zone,
                slot=None if event else t,
                event=observation(event) if event else None,
                history=tuple(s for seq, s in evidence if event is None or seq < event["seq"]),
                coverage_from=coverage if not truncated else None,
                last_hit=last,
            )
            stats[result] = stats.get(result, 0) + 1
            if result == "candidate":
                last = t
                day = r.day(t.timestamp())
                days[day] = days.get(day, 0) + 1
        if max(days.values(), default=0) > 6:
            raise ValueError("TOO_BROAD: >6 candidates per day")
        busy = isinstance(on, Event) and on.signal in (
            "desktop.window_span",
            "mobile.app_usage",
            "mobile.location",
            "camera.presence_span",
        )
        mode = (
            "observing"
            if busy
            and actor != "user"
            and (not days or truncated or (isinstance(on, Event) and not on.where))
            else "active"
        )
        return {
            "mode": mode,
            "replay": {"observations": min(len(samples), 2000), "truncated": truncated, **stats},
            "next_slots": upcoming,
            "previous": json.loads(old["spec"]) if old else None,
            "warnings": [] if days else ["NO_POSITIVE_SAMPLE"],
        }

    def publish(
        self,
        u: str,
        room: str,
        spec: Rule,
        rid: str,
        version: int | None,
        actor: str,
        reason: str,
        evidence: list[str],
        preview: dict[str, Any],
    ) -> None:
        r = self.r
        revision = (version or 0) + 1
        raw = spec.model_dump_json()
        signal = spec.on.signal if isinstance(spec.on, Event) else None
        seq = r.fetch("SELECT coalesce(max(seq),0) FROM support_signals WHERE user_id=?", u)[0]
        due = next_due(spec, r.store.now_utc(), r.zone)
        r.db.execute(
            "INSERT INTO support_rules(id,user_id,focus_id,"
            "revision,status,signal,fingerprint,next_due,"
            "expires,effective_seq,effective,spec) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET status=excluded.status,"
            "paused_by=NULL,revision=excluded.revision,"
            "fingerprint=excluded.fingerprint,next_due=excluded.next_due,signal=excluded.signal,"
            "expires=excluded.expires,effective_seq=excluded.effective_seq,effective=excluded.effective,spec=excluded.spec",
            (
                rid,
                u,
                spec.focus_id,
                revision,
                preview["mode"],
                signal,
                fingerprint(spec),
                due,
                spec.expires_at.timestamp(),
                seq,
                r.now(),
                raw,
            ),
        )
        r.db.execute(
            "INSERT INTO support_rule_versions VALUES(?,?,?,?,?,?,?,?,?)",
            (
                u,
                rid,
                revision,
                raw,
                r.now(),
                actor,
                reason,
                encode_json(evidence),
                encode_json(preview),
            ),
        )

    def control(
        self, u: str, room: str, rid: str, version: int, status: str, actor: str, reason: str
    ) -> None:
        row = self.current(u, room, rid)
        if row["paused_by"] == "user" and actor != "user":
            raise ValueError("USER_LOCKED")
        if version != row["revision"] or status not in ("paused", "retired"):
            raise ValueError("VERSION_CONFLICT")
        self.r.db.execute(
            "UPDATE support_rules SET status=?,paused_by=?,next_due=NULL WHERE id=?",
            (status, actor, rid),
        )
        if actor == "user":
            self.r.db.execute(
                "UPDATE support_handoffs SET state='cancelled' WHERE user_id=? AND state IN "
                "('pending','queued','admitted','selected') AND id IN "
                "(SELECT a.id FROM support_actions a JOIN support_hits h ON h.candidate=a.batch "
                "WHERE h.rule_id=?)",
                (u, rid),
            )
            self.r.db.execute(
                "UPDATE dispatch_jobs SET status='expired' WHERE status='queued' AND job_id IN "
                "(SELECT job_id FROM support_handoffs WHERE user_id=? AND state='cancelled')",
                (u,),
            )
            self.r.handoffs.revoke(u)
            self.r.db.execute(
                "UPDATE support_state SET policy_epoch=policy_epoch+1 WHERE user_id=?", (u,)
            )
        self.r.action(u, room, row["focus_id"], rid, status, reason)

    def check(self, row: sqlite3.Row, event: sqlite3.Row | None, slot: datetime | None) -> None:
        r = self.r
        u, room, rid, rev = row["user_id"], row["room"], row["id"], row["revision"]
        spec = Rule.model_validate_json(row["spec"])
        now = r.store.now_utc()
        if event:
            if event["seq"] <= row["effective_seq"] or event["room"] not in ("", room):
                return
            t = instant(event["known"])
            key = f"event/{event['seq']}"
            deadline = min(event["occurred"] + spec.grace_s, event["valid_until"] or float("inf"))
        else:
            assert slot is not None
            t = slot
            key = "slot/" + slot.astimezone(r.zone).strftime("%Y-%m-%dT%H:%M")
            deadline = slot.timestamp() + spec.grace_s
        f = r.focus(u, room, spec.focus_id)
        if not r.available(f) or not sources(spec) <= r.catalog.keys():
            return
        deadline = min(deadline, row["expires"], f["expires"])
        # Only issue window queries when the event, time and cooldown already match.
        item = observation(event) if event else None
        last_hit = instant(row["last_hit"]) if row["last_hit"] else None
        reason = evaluate(spec, now, zone=r.zone, event=item, slot=slot, last_hit=last_hit)
        if reason == "unknown" and any(isinstance(g, Count) for g in spec.guards):
            history, coverage = self.history(u, room, spec, t, event["seq"] if event else None)
            reason = evaluate(
                spec,
                now,
                zone=r.zone,
                event=observation(event) if event else None,
                slot=slot,
                history=history,
                coverage_from=coverage,
                last_hit=instant(row["last_hit"]) if row["last_hit"] else None,
            )
        if deadline <= r.now():
            reason = "stale"
        if reason == "candidate" and (row["cooldown_until"] or 0) > r.now():
            reason = "cooldown"
        r.bump(u, reason, rid, rev)
        if reason != "candidate":
            return
        if r.one(
            "SELECT 1 FROM support_hits WHERE user_id=? "
            "AND rule_id=? AND revision=? AND source_key=?",
            u,
            rid,
            rev,
            key,
        ):
            return
        matches_today = r.fetch(
            "SELECT n FROM support_daily_stats WHERE user_id=? AND day=? AND rule_id=? "
            "AND revision=? AND metric='candidate'",
            u,
            r.day(r.now()),
            rid,
            rev,
        )[0]
        if matches_today > 6:
            self.control(u, room, rid, rev, "paused", "system", "当天命中过密，暂停并等待复查")
            return
        observed = row["status"] == "observing" or r.cfg.mode == "observe"
        cid = (
            None
            if observed
            else r.enqueue(
                u,
                room,
                "rule",
                spec.question,
                min(r.now() + r.cfg.merge_seconds, deadline - 1),
                deadline,
                spec.focus_id,
            )
        )
        details = {
            "question": spec.question,
            "ref": event["source_ref"] if event else key,
            "time": t.isoformat(),
            "fields": json.loads(event["fields"]) if event else {},
        }
        r.db.execute(
            "INSERT INTO support_hits VALUES(?,?,?,?,?,?,?,?,?)",
            (
                u,
                rid,
                rev,
                key,
                cid,
                r.now(),
                deadline,
                "observed" if observed else "queued",
                encode_json(details),
            ),
        )
        if cid or observed:
            r.db.execute(
                "UPDATE support_rules SET last_hit=?,cooldown_until=? WHERE id=?",
                (r.now(), r.now() + spec.cooldown_s, rid),
            )

    def scan(self, u: str) -> bool:
        r = self.r
        state = r.state(u)
        now = r.now()
        rooms = r.store.user_conversation_ids(u)
        rows = r.rows(
            "SELECT * FROM support_signals WHERE user_id=? AND seq>? ORDER BY seq LIMIT 128",
            u,
            state["cursor_seq"],
        )
        cutoff = rows[-1]["known"] if len(rows) == 128 else now
        events: list[tuple[float, sqlite3.Row | None, str | None]] = [
            (s["known"], s, None) for s in rows
        ]
        slots = {}
        for row in r.rows(
            "SELECT * FROM support_rules WHERE user_id=? AND status IN ('active','observing') "
            "AND next_due<=?",
            u,
            cutoff,
        ):
            spec = Rule.model_validate_json(row["spec"])
            at = instant(row["next_due"])
            if isinstance(spec.on, Daily):
                recent = daily_slots(spec.on, instant(cutoff - 8 * 86400), instant(cutoff), r.zone)
                if recent:
                    at = max(at, recent[-1])
            slots[row["id"]] = at
            events.append((at.timestamp(), None, row["id"]))
        for _, ev, rid in sorted(events, key=lambda x: x[0]):
            if ev:
                room = ev["room"]
                if (
                    ev["signal"] == "conversation.settled"
                    and ev["known"] > now - 3600
                    and not r.one(
                        "SELECT 1 FROM support_candidates WHERE user_id=? AND room=? "
                        "AND kind='capture' AND state IN ('pending','running')",
                        u,
                        room,
                    )
                ):
                    r.enqueue(
                        u,
                        room,
                        "dialogue",
                        ev["source_ref"],
                        now + r.cfg.dialogue_delay,
                        now + 3600,
                    )
                if (
                    ev["signal"] == "board.published"
                    and len(rooms) == 1
                    and ev["known"] > now - 4 * 3600
                    and (ev["known"] - (r.state(u)["last_board"] or 0) >= 14400)
                ):
                    r.enqueue(
                        u,
                        rooms[0],
                        "board",
                        "黑板有新的活动摘要",
                        now + r.cfg.merge_seconds,
                        now + 3600,
                    )
                    r.db.execute("UPDATE support_state SET last_board=? WHERE user_id=?", (now, u))
            for rule in r.rows(
                "SELECT r.*,f.room FROM support_rules r JOIN support_focus f ON f.id=r.focus_id "
                "WHERE r.user_id=? AND r.status IN ('active','observing') AND "
                "(r.id=? OR r.signal=?)",
                u,
                rid,
                ev["signal"] if ev else None,
            ):
                self.check(rule, ev, slots.get(rid) if rid else None)
                if rid:
                    spec = Rule.model_validate_json(rule["spec"])
                    due = next_due(spec, instant(cutoff), r.zone)
                    r.db.execute(
                        "UPDATE support_rules SET next_due=?,status=CASE WHEN ? IS NULL "
                        "THEN 'spent' ELSE status END WHERE id=?",
                        (due, due, rid),
                    )
        if rows:
            r.db.execute(
                "UPDATE support_state SET cursor_seq=?,last_match=? WHERE user_id=?",
                (rows[-1]["seq"], now, u),
            )
        r.db.execute(
            "UPDATE support_rules SET status='expired' WHERE user_id=? AND expires<=? "
            "AND status IN ('active','paused','observing')",
            (u, now),
        )
        for focus in r.rows(
            "SELECT * FROM support_focus WHERE user_id=? AND status='active' AND review_at<=? "
            "AND expires>?",
            u,
            now,
            now,
        ):
            if r.available(focus):
                r.enqueue(
                    u,
                    focus["room"],
                    "review",
                    focus["next_step"],
                    now,
                    min(focus["expires"], now + 21600),
                    focus["id"],
                )
                r.db.execute("UPDATE support_focus SET review_at=NULL WHERE id=?", (focus["id"],))
                r.dirty(u, "support/focus.md")
        expired = r.db.execute(
            "UPDATE support_focus SET status='expired' WHERE user_id=? AND expires<=? "
            "AND status IN ('active','paused')",
            (u, now),
        )
        if expired.rowcount:
            r.dirty(u, "support/focus.md")
        if rooms:
            review = Daily(kind="daily", local_time="08:30", weekdays=list(range(1, 8)))
            due = not state["last_review"] or any(
                daily_slots(
                    review.model_copy(update={"local_time": hour}),
                    instant(max(now - 86400, state["last_review"])),
                    instant(now),
                    r.zone,
                )
                for hour in ("08:30", "20:30")
            )
            if due:
                for room in rooms:
                    if not state["last_review"] or r.one(
                        "SELECT 1 FROM support_focus WHERE user_id=? AND room=? "
                        "AND status='active' UNION ALL SELECT "
                        "1 FROM support_signals WHERE user_id=? "
                        "AND room IN ('',?) AND known>? UNION ALL "
                        "SELECT 1 FROM schedules WHERE user_id=? "
                        "AND conversation_id=? AND triggered_at IS NULL LIMIT 1",
                        u,
                        room,
                        u,
                        room,
                        state["last_review"],
                        u,
                        room,
                    ):
                        r.enqueue(
                            u,
                            room,
                            "discovery",
                            "近期日程、未完成事项、规则质量与新机会",
                            now,
                            now + 10800,
                        )
                r.db.execute("UPDATE support_state SET last_review=? WHERE user_id=?", (now, u))
                r.db.execute(
                    "DELETE FROM support_signals WHERE user_id=? AND seq<=? AND known<?",
                    (u, state["cursor_seq"], now - 15 * 86400),
                )
                r.db.execute(
                    "DELETE FROM support_artifacts WHERE user_id=? AND expires<=?", (u, now)
                )
        return len(rows) == 128
