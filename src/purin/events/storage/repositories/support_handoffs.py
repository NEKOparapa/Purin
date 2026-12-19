"""Trusted handoffs are internal notifications. Only foreground tools may use their files."""

import json
import sqlite3
from datetime import datetime
from hashlib import sha256
from typing import TYPE_CHECKING, Any

from purin.events.core.types import Device, EventInput
from purin.events.storage import notifications
from purin.events.storage.codec import encode_json
from purin.events.storage.repositories.support import instant
from purin.memory.security import redact

if TYPE_CHECKING:
    from purin.events.storage.repositories.support import SupportStore

LIVE = ("pending", "queued", "admitted", "selected")


class Handoffs:
    def __init__(self, r: "SupportStore"):
        self.r = r

    def record(
        self,
        h: sqlite3.Row,
        source: str,
        ref: str,
        kind: str,
        summary: str = "",
        follow_up: str = "",
        until: float | None = None,
    ) -> bool:
        r = self.r
        inserted = r.db.execute(
            "INSERT OR IGNORE INTO support_feedback(user_id,support_id,source,ref,"
            "kind,summary,follow_up,until_at,occurred) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                h["user_id"],
                h["id"],
                source,
                ref,
                kind,
                redact(summary)[:1000],
                redact(follow_up)[:800],
                until,
                r.now(),
            ),
        )
        if inserted.rowcount:
            for row in r.rows(
                "SELECT h.rule_id,h.revision FROM support_hits h JOIN support_actions a "
                "ON a.batch=h.candidate WHERE a.id=?",
                h["id"],
            ):
                r.bump(h["user_id"], kind, row["rule_id"], row["revision"])
            r.dirty(h["user_id"], f"support/history/{r.day(h['created'])}.md")
            return True
        return False

    def valid(self, h: sqlite3.Row) -> bool:
        r = self.r
        return bool(
            h["state"] in LIVE
            and h["expires"] > r.now()
            and r.active(h["user_id"])
            and r.cfg.mode == "proactive"
            and json.loads(h["envelope"])["wake_policy"] in r.cfg.handoff_wake_policies
            and r.available(r.focus(h["user_id"], h["room"], h["focus_id"]))
        )

    def contact_allowed(self, h: sqlite3.Row, *, reserved: bool = False) -> bool:
        r = self.r
        u = h["user_id"]
        if not self.valid(h):
            return False
        local = r.store.now_utc().astimezone(r.zone)
        clock = local.strftime("%H:%M")
        quiet = r.cfg.quiet_hours

        def inside(start: str, end: str) -> bool:
            return start <= clock < end if start <= end else clock >= start or clock < end

        if inside(quiet.start, quiet.end):
            return False
        for pref in r.preferences(r.focus(u, h["room"], h["focus_id"])):
            if pref["windows"]:
                w = json.loads(pref["windows"])
                day = local.isoweekday()
                if w["start"] > w["end"] and clock < w["end"]:
                    day = (day - 2) % 7 + 1
                if day not in w["weekdays"] or not inside(w["start"], w["end"]):
                    return False
        return bool(
            reserved
            or (h["contacted"] and r.now() - h["contacted"] < 300)
            or (
                r.count(u, "contacts") < r.cfg.max_contacts_per_day
                and (r.state(u)["last_contact"] or 0) + r.cfg.min_contact_interval_s <= r.now()
            )
        )

    def contact(self, h: sqlite3.Row) -> None:
        r = self.r
        if not h["contacted"] or r.now() - h["contacted"] >= 300:
            r.bump(h["user_id"], "contacts")
            r.db.execute("UPDATE support_handoffs SET contacted=? WHERE id=?", (r.now(), h["id"]))
            r.db.execute(
                "UPDATE support_state SET last_contact=? WHERE user_id=?", (r.now(), h["user_id"])
            )

    def queue(self, u: str) -> bool:
        r = self.r
        sent = False
        for h in r.rows(
            "SELECT * FROM support_handoffs WHERE user_id=? AND state='pending' AND ready<=? "
            "ORDER BY ready LIMIT 16",
            u,
            r.now(),
        ):
            if not self.valid(h):
                r.db.execute("UPDATE support_handoffs SET state='expired' WHERE id=?", (h["id"],))
                continue
            data = json.loads(h["envelope"])
            room = h["room"]
            policy = data["wake_policy"]
            if policy == "when_idle" and (
                not self.contact_allowed(h)
                or r.one(
                    "SELECT 1 FROM dispatch_jobs WHERE conversation_id=? AND layer='conversation' "
                    "AND status IN ('queued','running')",
                    room,
                )
                or r.count(u, "main_wakes") >= r.cfg.max_main_wakes_per_day
            ):
                r.db.execute(
                    "UPDATE support_handoffs SET ready=? WHERE id=?", (r.now() + 60, h["id"])
                )
                continue
            device = "purin:internal:support:" + sha256(u.encode()).hexdigest()
            r.store._register_device(
                Device(user_id=u, device_id=device, allowed_layers=("notification",))
            )
            target = None
            if policy == "when_idle":
                recent = r.one(
                    "SELECT data FROM conversation_events WHERE user_id=? AND conversation_id=? "
                    "ORDER BY seq DESC LIMIT 1",
                    u,
                    room,
                )
                if recent:
                    original = json.loads(recent[0])
                    target = original.get("reply_device_id") or original["device_id"]
                bindings = r.rows(
                    "SELECT device_id,digest FROM http_device_credentials WHERE "
                    "json_extract(binding,'$.user_id')=? AND "
                    "json_extract(binding,'$.conversation_id')=?",
                    u,
                    room,
                )
                if any(b["device_id"] == target and b["digest"] is None for b in bindings):
                    target = None
                active = [b["device_id"] for b in bindings if b["digest"] is not None]
                if target is None and len(active) == 1:
                    target = active[0]
                r.bump(u, "main_wakes")
            event = EventInput(
                device_id=device,
                layer="notification",
                type="support.handoff",
                producer_event_id=h["id"],
                correlation_id=h["id"],
                source_id="支援 Agent",
                conversation_id=room,
                reply_device_id=target,
                wake_policy=policy,
                coalesce_key="support:"
                + h["focus_id"]
                + ":"
                + sha256(data["topic"].encode()).hexdigest(),
                occurred_at=instant(h["created"]),
                expires_at=instant(h["expires"]),
                payload=data["payload"],
            )
            r.store._check_event_size(event)
            receipt = r.store._append_event(event)
            r.db.execute(
                "UPDATE support_handoffs SET event_id=?,job_id=?,state='queued' WHERE id=?",
                (receipt.event.event_id, receipt.job_id, h["id"]),
            )
            sent = True
        r.db.execute(
            "UPDATE support_handoffs SET state='expired' WHERE user_id=? AND expires<=? "
            "AND state IN ('pending','queued','admitted','selected')",
            (u, r.now()),
        )
        r.db.execute(
            "UPDATE support_handoffs SET state=(SELECT status FROM "
            "dispatch_jobs WHERE job_id=support_handoffs.job_id)"
            " WHERE user_id=? AND state='queued' AND EXISTS(SELECT 1 FROM dispatch_jobs WHERE "
            "job_id=support_handoffs.job_id AND status IN ('superseded','expired'))",
            (u,),
        )
        self.revoke(u)
        return sent

    def admit(self, job: str, run: str) -> bool:
        r = self.r
        h = r.one("SELECT * FROM support_handoffs WHERE job_id=?", job)
        if h is None or not self.valid(h):
            return False
        r.db.execute(
            "UPDATE support_handoffs SET input_run=?,state='admitted' WHERE id=?", (run, h["id"])
        )
        self.record(h, "runtime", run, "admitted")
        return True

    def lookup(self, u: str, room: str, sid: str) -> sqlite3.Row:
        return self.r.fetch(
            "SELECT * FROM support_handoffs WHERE user_id=? AND room=? AND id=? "
            "AND input_run IS NOT NULL",
            u,
            room,
            sid,
        )

    def artifact(self, u: str, room: str, sid: str, aid: str) -> notifications.FileSnapshot:
        h = self.lookup(u, room, sid)
        if not self.valid(h):
            raise ValueError("材料授权已失效")
        f = self.r.fetch(
            "SELECT a.* FROM support_artifacts a JOIN "
            "support_handoff_files b ON a.id=b.artifact_id "
            "WHERE a.user_id=? AND a.room=? AND a.focus_id=? "
            "AND b.support_id=? AND a.id=? AND a.expires>?",
            u,
            room,
            h["focus_id"],
            sid,
            aid,
            self.r.now(),
        )
        if sha256(f["data"]).hexdigest() != f["digest"]:
            raise ValueError("材料校验失败")
        return notifications.FileSnapshot(f["name"], f["content_type"], f["data"])

    def pure(self, run: str) -> bool:
        return bool(
            self.r.one(
                "SELECT 1 FROM support_handoffs h WHERE (h.input_run=? OR h.job_id=?) "
                "AND NOT EXISTS(SELECT 1 FROM dispatch_jobs j WHERE input_run_id=? "
                "AND NOT EXISTS(SELECT 1 FROM support_handoffs s WHERE s.job_id=j.job_id))",
                run,
                run,
                run,
            )
        )

    def selected(self, run: str) -> list[sqlite3.Row]:
        return self.r.rows(
            "SELECT * FROM support_handoffs WHERE selected_run=? AND state='selected'", run
        )

    def allow_tool(self, run: str, name: str) -> bool:
        if not self.pure(run):
            return True
        if name in {
            "support_feedback",
            "support_artifact_read",
            "user_inbox_read",
            "end_session",
            "time_query",
            "schedule_read",
            "calendar_query",
            "device_statuses",
        }:
            return True
        if name in {"user_message", "device_notify", "schedule_write"}:
            return any(self.contact_allowed(h) for h in self.selected(run))
        return False

    def output(self, run: str, output_id: str) -> bool:
        pure = self.pure(run)
        chosen = self.selected(run)
        if pure and not chosen:
            return False
        if pure and not all(self.contact_allowed(h) for h in chosen):
            return False
        counted = any(h["contacted"] and self.r.now() - h["contacted"] < 300 for h in chosen)
        for h in chosen:
            if self.valid(h):
                if pure and (not h["contacted"] or self.r.now() - h["contacted"] >= 300):
                    if not counted:
                        self.contact(h)
                        counted = True
                    else:
                        self.r.db.execute(
                            "UPDATE support_handoffs SET contacted=? WHERE id=?",
                            (self.r.now(), h["id"]),
                        )
                self.link(h, output_id, "output" if pure else "answer")
                self.record(h, "runtime", output_id, "reply_created")
        return True

    def link(self, h: sqlite3.Row, ref: str, kind: str) -> None:
        self.r.db.execute(
            "INSERT OR IGNORE INTO support_deliveries(resource,support_id,kind) VALUES(?,?,?)",
            (ref, h["id"], kind),
        )

    def _notification_sources(
        self, u: str, room: str, run: str | None, sids: tuple[str, ...]
    ) -> tuple[bool, list[sqlite3.Row]]:
        if not run:
            if sids:
                raise ValueError("缺少主会话运行")
            return False, []
        pure = self.pure(run)
        items = {h["id"]: h for h in self.selected(run)} if pure else {}
        if pure and not set(sids) <= items.keys():
            raise ValueError("请先选择支援交接")
        for sid in sids:
            items[sid] = self.lookup(u, room, sid)
        if pure and not items:
            raise ValueError("请先选择有效支援交接")
        for h in items.values():
            if pure and self.r.one(
                "SELECT 1 FROM support_deliveries WHERE support_id=? "
                "AND kind IN ('schedule','notification')",
                h["id"],
            ):
                raise ValueError("这份支援材料已排期或已投递")
            if not self.valid(h) or (pure and not self.contact_allowed(h)):
                raise ValueError("支援已撤销或当前不允许联系")
        return pure, list(items.values())

    def notified(self, u: str, room: str, run: str | None, ref: str, sids: tuple[str, ...]) -> None:
        """Check permission and record immediate delivery in the inbox transaction."""
        pure, items = self._notification_sources(u, room, run, sids)
        if pure:
            self.contact(items[0])
        for h in items:
            self.link(h, ref, "notification")
        if items:
            self.delivery(ref, "inbox")

    def scheduled(
        self, u: str, room: str, run: str | None, ref: str, sids: tuple[str, ...]
    ) -> None:
        pure, items = self._notification_sources(u, room, run, sids)
        for h in items:
            due = self.r.fetch("SELECT trigger_at FROM schedules WHERE id=?", ref)[0]
            if datetime.fromisoformat(due).timestamp() >= h["expires"]:
                raise ValueError("排期超出支援交接的有效时间")
            self.link(h, ref, "schedule" if pure else "requested")
            self.record(h, "runtime", ref, "scheduled")

    def revoke(self, u: str) -> None:
        """Cancel only unsent support actions. Keep ordinary chat replies intact."""
        r = self.r
        for row in r.rows(
            "SELECT d.resource,d.kind,h.* FROM support_deliveries d JOIN support_handoffs h "
            "ON d.support_id=h.id WHERE h.user_id=? AND h.state NOT IN "
            "('pending','queued','admitted','selected') AND d.device_result IS NULL "
            "AND d.kind IN ('output','schedule','requested')",
            u,
        ):
            ref = row["resource"]
            if row["kind"] == "output":
                cancelled = r.db.execute(
                    "UPDATE outputs SET status='cancelled' WHERE output_id=? AND status='pending'",
                    (ref,),
                )
            else:
                cancelled = r.db.execute(
                    "DELETE FROM schedules WHERE id=? AND triggered_at IS NULL", (ref,)
                )
            if cancelled.rowcount:
                self.record(row, "runtime", ref, "cancelled")
            r.db.execute(
                "UPDATE support_deliveries SET device_result='closed' WHERE resource=?",
                (ref,),
            )

    def deliverable(self, output: str) -> bool:
        return all(
            self.contact_allowed(h, reserved=True)
            for h in self.r.rows(
                "SELECT h.* FROM support_deliveries d JOIN support_handoffs h "
                "ON d.support_id=h.id WHERE d.resource=? AND d.kind='output'",
                output,
            )
        )

    def delivery(self, ref: str, kind: str) -> None:
        for h in self.linked(ref):
            self.record(h, "runtime", ref, kind)
            if kind in ("delivered", "inbox", "cancelled", "failed"):
                self.r.db.execute(
                    "UPDATE support_deliveries SET device_result=? WHERE resource=?",
                    (kind, ref),
                )

    def linked(self, ref: str) -> list[sqlite3.Row]:
        return self.r.rows(
            "SELECT h.* FROM support_handoffs h JOIN support_deliveries d "
            "ON h.id=d.support_id WHERE d.resource=?",
            ref,
        )

    def feedback(
        self,
        u: str,
        room: str,
        sid: str,
        run: str,
        call: str,
        kind: str,
        summary: str,
        evidence: str | None,
        until: float | None,
        follow_up: str,
        change: dict[str, Any] | None,
        *,
        stop_scope: str = "focus",
    ) -> None:
        r = self.r
        h = self.lookup(u, room, sid)
        f = r.focus(u, room, h["focus_id"])
        origin = "main"
        ref = run + "/" + call
        if kind in ("accepted", "declined", "snoozed", "preference_changed", "stopped"):
            if not evidence or not evidence.startswith("event:"):
                raise ValueError("必须关联明确的用户输入 event:ID")
            r.fetch(
                "SELECT 1 FROM dispatch_jobs WHERE user_id=? "
                "AND conversation_id=? AND layer='conversation'"
                " AND event_id=? AND input_run_id=?",
                u,
                room,
                evidence[6:],
                run,
            )
            origin = "user"
            ref = evidence
        if r.one(
            "SELECT 1 FROM support_feedback WHERE support_id=? AND source=? AND ref=? AND kind=?",
            sid,
            origin,
            ref,
            kind,
        ):
            return
        if kind == "selected" and self.pure(run) and h["input_run"] != run:
            raise ValueError("只可选择本轮接纳的支援")
        if not self.valid(h) and kind not in ("stopped", "preference_changed"):
            raise ValueError("交接已结束")
        if kind in ("deferred", "snoozed") and (
            until is None or not r.now() < until < f["expires"]
        ):
            raise ValueError("请提供事项有效期内的复查时间")
        if (
            kind == "deferred"
            and h["parent"]
            and r.one(
                "SELECT 1 FROM support_feedback WHERE support_id=? AND kind='deferred'", h["parent"]
            )
        ):
            raise ValueError("已延后一次，请跳过或等待新的用户依据")
        if not self.record(h, origin, ref, kind, summary, follow_up, until):
            return
        fid = f["id"]
        if kind == "selected":
            r.db.execute(
                "UPDATE support_handoffs SET state='selected',selected_run=? WHERE id=?", (run, sid)
            )
        elif kind == "stopped":
            if stop_scope == "focus":
                r.change_focus(u, fid, "paused", "user")
            else:
                target = stop_scope + ":" + f[stop_scope]
                r.db.execute(
                    "INSERT INTO support_preferences(user_id,room,target,blocked,evidence) "
                    "VALUES(?,?,?,1,?) ON CONFLICT DO UPDATE "
                    "SET blocked=1,evidence=excluded.evidence",
                    (u, room, target, ref),
                )
                r.refresh_inbox_blocks(u, room, target)
                for focus in r.rows(
                    "SELECT * FROM support_focus WHERE user_id=? AND room=? AND status='active'",
                    u,
                    room,
                ):
                    if focus[stop_scope] == f[stop_scope]:
                        r.cancel(u, focus["id"])
        elif kind in ("snoozed", "deferred", "needs_work"):
            if kind == "needs_work" and h["parent"]:
                raise ValueError("本次交接已经补充过，请等待新依据")
            if kind in ("snoozed", "deferred"):
                r.db.execute(
                    "INSERT INTO support_preferences(user_id,room,"
                    "target,snooze,evidence) VALUES(?,?,?,?,?) "
                    "ON CONFLICT DO UPDATE SET snooze=excluded.snooze,evidence=excluded.evidence",
                    (u, room, fid, until, ref),
                )
            r.cancel(u, fid)
            r.db.execute(
                "UPDATE support_focus SET review_at=?,"
                "version=version+1,next_step=?,updated=? WHERE id=?",
                (
                    until if kind != "needs_work" else r.now() + 900,
                    follow_up or summary,
                    r.now(),
                    fid,
                ),
            )
            r.db.execute("UPDATE support_handoffs SET state=? WHERE id=?", (kind, sid))
        elif kind == "preference_changed":
            if not change:
                raise ValueError("缺少偏好")
            change = dict(change)
            if change["start"] == change["end"]:
                raise ValueError("请给出有效联系时段")
            scope = change.pop("scope")
            target = {
                "focus": fid,
                "target": "target:" + f["target"],
                "category": "category:" + f["category"],
            }[scope]
            r.db.execute(
                "INSERT INTO support_preferences(user_id,room,"
                "target,windows,evidence) VALUES(?,?,?,?,?) "
                "ON CONFLICT DO UPDATE SET windows=excluded.windows,evidence=excluded.evidence",
                (u, room, target, encode_json(change), ref),
            )
            r.db.execute(
                "UPDATE support_state SET policy_epoch=policy_epoch+1 WHERE user_id=?", (u,)
            )
        elif kind in ("skipped", "declined"):
            r.db.execute("UPDATE support_handoffs SET state=? WHERE id=?", (kind, sid))
            self.revoke(u)
        r.dirty(u, "support/focus.md")
