"""Capability-scoped tools. Stage writes across model turns without holding a DB transaction."""

import json
import sqlite3
from collections.abc import Callable
from hashlib import sha256
from typing import Annotated, Any, Literal

from pydantic import Field

from purin.agent import Tool, ToolContext, ToolResult
from purin.agent.tools.user_inbox import create_user_inbox_tools
from purin.events.core.support import (
    DEFAULT_PATROL_WEEKDAYS,
    LocalTime,
    PatrolSchedule,
    Rule,
    ShortText,
    Strict,
    Timestamp,
)
from purin.events.storage.codec import encode_json
from purin.events.storage.repositories.support import SupportStore, instant, uid
from purin.memory.security import redact, validate_content

type Summary = Annotated[str, Field(min_length=1, max_length=800)]


class Catalog(Strict):
    signal: ShortText | None = None


class Focus(Strict):
    op: Literal["list", "get", "create", "update", "close"]
    focus_id: ShortText | None = None
    expected_version: int | None = None
    goal: Summary | None = None
    basis: Literal["user_stated", "inferred"] = "inferred"
    category: ShortText = "general"
    target: ShortText | None = None
    evidence_refs: list[ShortText] = Field(default_factory=list, max_length=8)
    next_step: Summary | None = None
    stop_when: Summary | None = None
    review_at: Timestamp | None = None
    expires_at: Timestamp | None = None


class Listing(Strict):
    focus_id: ShortText | None = None
    status: ShortText | None = None
    cursor: int = Field(default=0, ge=0)


class Inspect(Strict):
    rule_id: ShortText
    days: int = Field(default=7, ge=1, le=30)
    sample_limit: int = Field(default=5, ge=1, le=20)


class Preview(Strict):
    spec: Rule
    rule_id: ShortText | None = None
    expected_version: int | None = None


class Apply(Strict):
    preview_token: ShortText
    change_reason: Summary
    evidence_refs: list[ShortText] = Field(min_length=1, max_length=8)


class Control(Strict):
    rule_id: ShortText
    expected_version: int
    op: Literal["pause", "retire"]
    reason: Summary


class Prepare(Strict):
    focus_id: ShortText
    name: Annotated[str, Field(pattern=r"^[^/\\:\x00-\x1f]{1,100}\.(md|txt|csv|json)$")]
    content: Annotated[str, Field(min_length=1, max_length=65536)]
    summary: Summary
    expires_at: Timestamp


class Handoff(Strict):
    focus_id: ShortText
    topic: ShortText
    background: Summary
    prepared: Annotated[str, Field(min_length=1, max_length=4000)]
    suggestion: Summary
    evidence_refs: list[ShortText] = Field(min_length=1, max_length=8)
    artifact_ids: list[ShortText] = Field(default_factory=list, max_length=4)
    wake_policy: Literal["piggyback", "when_idle"]
    expires_at: Timestamp


class Strategy(Strict):
    content: Annotated[str, Field(min_length=1, max_length=4000)]
    evidence_refs: list[ShortText] = Field(min_length=1, max_length=8)


class Patrol(Strict):
    times: list[LocalTime] = Field(min_length=1, max_length=3)
    weekdays: list[Annotated[int, Field(ge=1, le=7)]] = Field(
        default_factory=lambda: list(DEFAULT_PATROL_WEEKDAYS), min_length=1, max_length=7
    )
    reason: Summary
    evidence_refs: list[ShortText] = Field(default_factory=list, max_length=8)


def tool[T: Strict](
    name: str, desc: str, params: type[T], handler: Callable[[T, ToolContext], object]
) -> Tool[T]:
    async def execute(args: T, ctx: ToolContext) -> ToolResult:
        try:
            validate_content(args.model_dump_json())
            return ToolResult(encode_json(handler(args, ctx)))
        except (ValueError, LookupError, sqlite3.IntegrityError) as exc:
            return ToolResult(redact(str(exc))[:500], True)

    return Tool(name, desc, params, execute)


class SupportSession:
    def __init__(self, r: SupportStore, u: str, room: str, batch: str, epoch: int):
        self.r = r
        self.u = u
        self.room = room
        self.batch = batch
        self.epoch = epoch
        self.pending: list[Callable[[], object]] = []
        self.tokens: dict[str, tuple[Preview, float, dict[str, Any]]] = {}
        self.edited: set[str] = set()
        self.handed: set[str] = set()

    def commit(self) -> None:
        if not self.r.active(self.u) or self.r.state(self.u)["policy_epoch"] != self.epoch:
            raise ValueError("POLICY_CHANGED")
        for write in self.pending:
            write()

    def view(self, fn: Callable[[], object], write: bool = False) -> object:
        # Roll back every preview including the session's own staged mutations.
        db = self.r.db
        db.execute("SAVEPOINT support_preview")
        try:
            self.commit()
            result = fn()
        finally:
            db.execute("ROLLBACK TO support_preview")
            db.execute("RELEASE support_preview")
        if write:
            self.pending.append(fn)
        return result

    def evidence(self, refs: list[str]) -> None:
        for ref in refs:
            if ref.startswith("event:"):
                self.r.fetch(
                    "SELECT 1 FROM dispatch_jobs WHERE user_id=? "
                    "AND conversation_id=? AND event_id=? "
                    "AND layer='conversation' UNION ALL SELECT 1 FROM support_signals "
                    "WHERE user_id=? AND room=? AND signal='schedule.due' AND source_ref=?",
                    self.u,
                    self.room,
                    ref[6:],
                    self.u,
                    self.room,
                    ref,
                )
            elif ref.startswith("schedule:"):
                self.r.fetch(
                    "SELECT 1 FROM schedules WHERE user_id=? AND conversation_id=? AND id=?",
                    self.u,
                    self.room,
                    ref[9:],
                )
            elif ref.startswith("focus:"):
                self.r.focus(self.u, self.room, ref[6:])
            elif ref.startswith("feedback:"):
                self.r.fetch(
                    "SELECT 1 FROM support_feedback b JOIN support_handoffs h ON b.support_id=h.id "
                    "WHERE h.user_id=? AND h.room=? AND b.seq=?",
                    self.u,
                    self.room,
                    ref[9:],
                )
            else:
                self.r.fetch(
                    "SELECT 1 FROM support_signals WHERE "
                    "user_id=? AND room IN ('',?) AND source_ref=?",
                    self.u,
                    self.room,
                    ref,
                )

    def focus(self, a: Focus, ctx: ToolContext) -> object:
        r, u, room = self.r, self.u, self.room
        fid = uid("focus") if a.op == "create" else a.focus_id or ""

        def apply() -> object:
            if a.op == "list":
                return [
                    dict(row)
                    for row in r.rows(
                        "SELECT * FROM support_focus WHERE user_id=? "
                        "AND room=? ORDER BY updated DESC LIMIT 30",
                        u,
                        room,
                    )
                ]
            old = None if a.op == "create" else r.focus(u, room, fid)
            if old:
                if a.op == "get":
                    return dict(old)
                if old["version"] != a.expected_version:
                    raise ValueError("VERSION_CONFLICT")
                if old["paused_by"] == "user" or old["status"] != "active":
                    raise ValueError("USER_LOCKED")
            self.evidence(a.evidence_refs)
            if a.op == "close":
                r.change_focus(u, fid, "closed", "agent")
            else:
                if not old and not (a.evidence_refs and a.stop_when and a.next_step and a.goal):
                    raise ValueError("需要 goal、evidence_refs、next_step 和 stop_when")
                if (
                    not old
                    and a.basis == "user_stated"
                    and not any(
                        k.startswith("event:")
                        and r.one(
                            "SELECT 1 FROM conversation_events WHERE "
                            "user_id=? AND conversation_id=? AND event_id=?",
                            u,
                            room,
                            k[6:],
                        )
                        for k in a.evidence_refs
                    )
                ):
                    raise ValueError("用户明确表达的目标必须引用用户事件")
                target = old["target"] if old else a.target or a.goal
                if not old and r.one(
                    "SELECT 1 FROM support_focus WHERE user_id=? AND room=? AND "
                    "(target=? OR goal=?) AND (status='active' OR paused_by='user')",
                    u,
                    room,
                    target,
                    a.goal,
                ):
                    raise ValueError("DUPLICATE_OR_LOCKED")
                expiry = (
                    a.expires_at.timestamp()
                    if a.expires_at
                    else old["expires"]
                    if old
                    else r.now() + (7 if a.basis == "inferred" else 60) * 86400
                )
                review = a.review_at.timestamp() if a.review_at else None
                if old and "review_at" not in a.model_fields_set:
                    review = old["review_at"]
                if not r.now() < expiry <= r.now() + 366 * 86400 or (
                    review and not r.now() + 60 <= review < expiry
                ):
                    raise ValueError("INVALID_REVIEW_OR_EXPIRY")
                if old:
                    r.db.execute(
                        "UPDATE support_focus SET version=version+1,goal=?,next_step=?,stop_when=?,"
                        "review_at=?,expires=?,updated=? WHERE id=?",
                        (
                            a.goal or old["goal"],
                            a.next_step or old["next_step"],
                            a.stop_when or old["stop_when"],
                            review,
                            expiry,
                            r.now(),
                            fid,
                        ),
                    )
                else:
                    r.db.execute(
                        "INSERT INTO support_focus VALUES(?,?,"
                        "?,1,?,?,?,?,?,?,?,'active',NULL,?,?,?)",
                        (
                            fid,
                            u,
                            room,
                            a.goal,
                            a.category,
                            target,
                            a.basis,
                            encode_json(a.evidence_refs),
                            a.next_step,
                            a.stop_when,
                            review,
                            expiry,
                            r.now(),
                        ),
                    )
                if not r.available(r.focus(u, room, fid)):
                    raise ValueError("USER_LOCKED")
                if old and expiry < old["expires"]:
                    r.store.for_you.limit_followup_expiry(u, room, fid, expiry)
                r.dirty(u, "support/focus.md")
            return {"staged": True, "focus_id": fid, "version": r.focus(u, room, fid)["version"]}

        return self.view(apply, a.op not in ("list", "get"))

    def catalog(self, a: Catalog, ctx: ToolContext) -> object:
        r = self.r
        if a.signal and a.signal not in r.catalog:
            raise ValueError("SOURCE_DISABLED")
        names = [a.signal] if a.signal else list(r.catalog)
        samples = {}
        for name in names:
            row = r.one(
                "SELECT fields,source_ref FROM support_signals WHERE user_id=? AND room IN ('',?) "
                "AND signal=? AND (valid_until IS NULL OR valid_until>?) ORDER BY seq DESC LIMIT 1",
                self.u,
                self.room,
                name,
                r.now(),
            )
            if row:
                samples[name] = {"fields": json.loads(row["fields"]), "ref": row["source_ref"]}
        return {
            "signals": {k: r.catalog[k] for k in names},
            "samples": samples,
            "enums": {
                k: v
                for k, v in {
                    "reader.progress": {"format": ["agent", "txt"]},
                    "mobile.location": {"kind": ["arrival", "departure"]},
                }.items()
                if k in names
            },
            "coverage_from": instant(r.state(self.u)["coverage"]).isoformat(),
            "timezone": r.zone.key,
            "limits": {
                "max_rules": r.cfg.max_rules,
                "per_focus": r.cfg.max_rules_per_focus,
                "max_rule_days": 30,
                "min_cooldown_s": 900,
                "daily_candidates_per_rule": 6,
            },
        }

    def listing(self, a: Listing, ctx: ToolContext) -> object:
        return self.view(
            lambda: [
                dict(row)
                for row in self.r.rows(
                    "SELECT r.* FROM support_rules r JOIN support_focus f "
                    "ON r.focus_id=f.id WHERE r.user_id=? AND "
                    "f.room=? AND (? IS NULL OR r.focus_id=?) "
                    "AND (? IS NULL OR r.status=?) ORDER BY r.id LIMIT 20 OFFSET ?",
                    self.u,
                    self.room,
                    a.focus_id,
                    a.focus_id,
                    a.status,
                    a.status,
                    a.cursor,
                )
            ]
        )

    def inspect(self, a: Inspect, ctx: ToolContext) -> object:
        def read() -> object:
            r = self.r
            return {
                "rule": dict(r.rules.current(self.u, self.room, a.rule_id)),
                "versions": [
                    dict(x)
                    for x in r.rows(
                        "SELECT * FROM support_rule_versions WHERE "
                        "rule_id=? ORDER BY revision DESC LIMIT 5",
                        a.rule_id,
                    )
                ],
                "stats": [
                    dict(x)
                    for x in r.rows(
                        "SELECT revision,metric,sum(n) AS count "
                        "FROM support_daily_stats WHERE rule_id=? "
                        "AND day>=? GROUP BY revision,metric",
                        a.rule_id,
                        r.day(r.now() - (a.days - 1) * 86400),
                    )
                ],
                "hits": [
                    dict(x)
                    for x in r.rows(
                        "SELECT * FROM support_hits WHERE rule_id=? ORDER BY created DESC LIMIT ?",
                        a.rule_id,
                        a.sample_limit,
                    )
                ],
                "feedback": [
                    dict(x)
                    for x in r.rows(
                        "SELECT b.kind,b.summary,b.follow_up FROM support_feedback "
                        "b JOIN support_actions a ON a.id=b.support_id "
                        "JOIN support_hits h ON h.candidate=a.batch "
                        "WHERE h.rule_id=? ORDER BY b.seq DESC LIMIT ?",
                        a.rule_id,
                        a.sample_limit,
                    )
                ],
            }

        return self.view(read)

    def preview(self, a: Preview, ctx: ToolContext) -> object:
        def check() -> object:
            result = self.r.rules.preview(self.u, self.room, a.spec, a.rule_id, a.expected_version)
            token = uid("preview")
            self.tokens[token] = (a, self.r.now() + 300, result)
            normalized = a.spec.model_dump(mode="json")
            previous = result["previous"] or {}
            return {
                "preview_token": token,
                "spec": normalized,
                "changed_fields": [k for k, v in normalized.items() if previous.get(k) != v],
                **result,
            }

        return self.view(check)

    def apply(self, a: Apply, ctx: ToolContext) -> object:
        if a.preview_token not in self.tokens:
            raise ValueError("INVALID_PREVIEW_TOKEN")
        p, expires, report = self.tokens[a.preview_token]
        rid = p.rule_id or uid("rule")
        if rid in self.edited or len(self.edited) >= 3:
            raise ValueError("QUOTA_EXCEEDED")

        def save() -> object:
            if expires <= self.r.now():
                raise ValueError("PREVIEW_EXPIRED")
            self.evidence(a.evidence_refs)
            current = self.r.rules.preview(self.u, self.room, p.spec, p.rule_id, p.expected_version)
            if current["mode"] != report["mode"]:
                raise ValueError("PREVIEW_EXPIRED")
            self.r.rules.publish(
                self.u,
                self.room,
                p.spec,
                rid,
                p.expected_version,
                "agent",
                a.change_reason,
                a.evidence_refs,
                report,
            )
            return {
                "staged": True,
                "rule_id": rid,
                "version": (p.expected_version or 0) + 1,
                "mode": report["mode"],
            }

        result = self.view(save, True)
        del self.tokens[a.preview_token]
        self.edited.add(rid)
        return result

    def control(self, a: Control, ctx: ToolContext) -> object:
        if a.rule_id in self.edited or len(self.edited) >= 3:
            raise ValueError("QUOTA_EXCEEDED")

        def save() -> object:
            self.r.rules.control(
                self.u,
                self.room,
                a.rule_id,
                a.expected_version,
                "paused" if a.op == "pause" else "retired",
                "agent",
                a.reason,
            )
            return {"staged": True}

        result = self.view(save, True)
        self.edited.add(a.rule_id)
        return result

    def prepare(self, a: Prepare, ctx: ToolContext) -> object:
        r = self.r
        aid = uid("art")

        def save() -> object:
            f = r.focus(self.u, self.room, a.focus_id)
            if not r.available(f) or not r.now() < a.expires_at.timestamp() <= f["expires"]:
                raise ValueError("INVALID_EXPIRY_OR_FOCUS")
            raw = a.content.encode()
            if len(raw) > 65536 or len(a.name.encode()) > 255:
                raise ValueError("FILE_TOO_LARGE")
            mime = {
                "md": "text/markdown",
                "txt": "text/plain",
                "csv": "text/csv",
                "json": "application/json",
            }[a.name.rsplit(".", 1)[-1]]
            r.db.execute(
                "INSERT INTO support_artifacts VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    aid,
                    self.u,
                    self.room,
                    a.focus_id,
                    a.name,
                    mime,
                    sha256(raw).hexdigest(),
                    raw,
                    a.expires_at.timestamp(),
                ),
            )
            r.action(self.u, self.room, a.focus_id, self.batch, "prepare", a.summary, key=aid)
            return {"staged": True, "artifact_id": aid, "size_bytes": len(raw)}

        return self.view(save, True)

    def handoff(self, a: Handoff, ctx: ToolContext) -> object:
        r, u, room = self.r, self.u, self.room
        sid = uid("sup")
        if a.focus_id in self.handed:
            raise ValueError("DUPLICATE")

        def save() -> object:
            f = r.focus(u, room, a.focus_id)
            if (
                r.cfg.mode != "proactive"
                or not r.available(f)
                or a.wake_policy not in r.cfg.handoff_wake_policies
            ):
                raise ValueError("USER_LOCKED")
            self.evidence(a.evidence_refs)
            if f["basis"] == "inferred" and a.wake_policy == "when_idle":
                # A concrete recent observation or schedule is required for proactive help.
                if not any(
                    ref.startswith(("event:", "schedule:", "activity:", "feedback:", "board:"))
                    for ref in a.evidence_refs
                ):
                    raise ValueError("主动交接需要新的活动、交流、日程或反馈依据")
            until = a.expires_at.timestamp()
            if not r.now() < until <= min(f["expires"], r.now() + 7 * 86400):
                raise ValueError("EXPIRES_OUT_OF_RANGE")
            files = []
            for aid in dict.fromkeys(a.artifact_ids):
                item = r.fetch(
                    "SELECT id AS artifact_id,name,content_type,"
                    "length(data) AS size_bytes FROM support_artifacts "
                    "WHERE id=? AND user_id=? AND room=? AND focus_id=? AND expires>=?",
                    aid,
                    u,
                    room,
                    a.focus_id,
                    until,
                )
                files.append(dict(item))
            payload = {
                "support_id": sid,
                "attachments": files,
                **a.model_dump(mode="json", exclude={"artifact_ids", "expires_at", "wake_policy"}),
            }
            envelope = encode_json(
                {"topic": a.topic, "payload": payload, "wake_policy": a.wake_policy}
            )
            if len(envelope.encode()) + 1024 > r.store.max_event_bytes:
                raise ValueError("HANDOFF_TOO_LARGE")
            previous = r.one(
                "SELECT id,envelope,state FROM support_handoffs "
                "WHERE focus_id=? ORDER BY created DESC LIMIT 1",
                a.focus_id,
            )
            if previous:
                old = json.loads(previous["envelope"])["payload"]
                if (
                    old["prepared"] == a.prepared
                    and old["evidence_refs"] == a.evidence_refs
                    and previous["state"] not in ("snoozed", "deferred")
                ):
                    raise ValueError("DUPLICATE")
            parent = (
                previous["id"]
                if previous and previous["state"] in ("deferred", "snoozed", "needs_work")
                else None
            )
            r.db.execute(
                "INSERT INTO support_handoffs(id,user_id,room,focus_id,"
                "parent,epoch,envelope,state,ready,expires,created)"
                " VALUES(?,?,?,?,?,?,?,'pending',?,?,?)",
                (sid, u, room, a.focus_id, parent, self.epoch, envelope, r.now(), until, r.now()),
            )
            for file in files:
                r.db.execute(
                    "INSERT INTO support_handoff_files VALUES(?,?)", (sid, file["artifact_id"])
                )
            r.action(
                u, room, a.focus_id, self.batch, "handoff", a.topic + " · " + a.prepared, key=sid
            )
            return {"staged": True, "support_id": sid}

        result = self.view(save, True)
        self.handed.add(a.focus_id)
        return result

    def strategy(self, a: Strategy, ctx: ToolContext) -> object:
        def save() -> object:
            self.evidence(a.evidence_refs)
            if len(self.r.store.user_conversation_ids(self.u)) != 1:
                raise ValueError("多会话账号请分别维护关注事项")
            self.r.dirty(self.u, "support/strategy.md", a.content)
            return {"staged": True}

        return self.view(save, True)

    def patrol(self, a: Patrol, ctx: ToolContext) -> object:
        schedule = PatrolSchedule(times=a.times, weekdays=a.weekdays)

        def save() -> object:
            if a.evidence_refs:
                self.evidence(a.evidence_refs)
            self.r.set_patrol(self.u, self.room, self.batch, schedule, a.reason)
            return {
                "staged": True,
                "times": schedule.times,
                "weekdays": schedule.weekdays,
            }

        return self.view(save, True)

    def _delivery_deadline(self, fid: str, followup: bool) -> float:
        focus = self.r.focus(self.u, self.room, fid)
        if not self.r.available(focus):
            raise ValueError("USER_LOCKED")
        if followup and focus["basis"] != "user_stated":
            raise ValueError("只能为用户明确提出的目标发布跟进")
        return float(focus["expires"])

    def tools(self) -> tuple[Tool[Any], ...]:
        r = self.r
        result: list[Tool[Any]] = [
            *create_user_inbox_tools(
                r.store, self.u, self.room, stage=self.view, resolve_focus=self._delivery_deadline
            ),
            tool(
                "support_focus",
                "管理关注事项。新建需 goal、next_step、stop_when、evidence_refs "
                "和稳定的 target。更新需 expected_version。复查用 review_at。"
                "仅维护内部记录。给用户的跟进卡片用 user_inbox_write。",
                Focus,
                self.focus,
            ),
            tool(
                "support_patrol",
                "修改全局定时巡检触发时间与星期（默认每天 06:00，"
                "times 填 HH:MM 列表，weekdays 填 1-7）。",
                Patrol,
                self.patrol,
            ),
            tool(
                "trigger_catalog",
                "查看授权信号、字段类型、最近样本、配额与观察起点。",
                Catalog,
                self.catalog,
            ),
            tool("trigger_list", "列出本会话规则，每页20条。", Listing, self.listing),
            tool("trigger_inspect", "查看某规则的版本、效果、命中与反馈。", Inspect, self.inspect),
            tool(
                "trigger_preview",
                "新增或修改规则前试跑。时间带时区，规则最长30天，修改提供 "
                "rule_id 和 expected_version。",
                Preview,
                self.preview,
            ),
            tool("trigger_apply", "按试跑令牌创建、修改或恢复规则，引用依据。", Apply, self.apply),
            tool("trigger_control", "暂停或淘汰自己的规则。", Control, self.control),
            tool(
                "support_prepare",
                "为 support_handoff 准备附件并返回 artifact_id。不会投递到「为你」。",
                Prepare,
                self.prepare,
            ),
            tool(
                "support_strategy",
                "有证据时更新支援经验全文，保留用户明确偏好。",
                Strategy,
                self.strategy,
            ),
        ]
        if len(r.store.user_conversation_ids(self.u)) != 1:
            result = [item for item in result if item.name != "support_strategy"]
        if r.cfg.mode == "proactive":
            result.append(
                tool(
                    "support_handoff",
                    "将信息和可选文件交给主 Agent 评估。最长七天，未向用户发送。",
                    Handoff,
                    self.handoff,
                )
            )
        return tuple(result)


class Window(Strict):
    scope: Literal["focus", "category", "target"]
    weekdays: list[Annotated[int, Field(ge=1, le=7)]] = Field(min_length=1, max_length=7)
    start: LocalTime
    end: LocalTime


class Feedback(Strict):
    support_id: ShortText
    result: Literal[
        "selected",
        "skipped",
        "deferred",
        "needs_work",
        "accepted",
        "declined",
        "stopped",
        "snoozed",
        "preference_changed",
    ]
    summary: Summary
    evidence_ref: ShortText | None = None
    follow_up: Summary | None = None
    until: Timestamp | None = None
    preference_change: Window | None = None
    stop_scope: Literal["focus", "category", "target"] = "focus"


class ReadArtifact(Strict):
    support_id: ShortText
    artifact_id: ShortText


class Capture(Strict):
    summary: Summary


def main_support_tools(r: SupportStore, u: str, room: str) -> tuple[Tool[Any], ...]:
    def capture(a: Capture, c: ToolContext) -> object:
        with r.store._transaction():
            ev = r.fetch(
                "SELECT event_id FROM dispatch_jobs WHERE input_run_id=? AND layer='conversation' "
                "AND user_id=? AND conversation_id=? ORDER BY seq DESC LIMIT 1",
                c.run_id,
                u,
                room,
            )
            ref = "event:" + ev[0]
            key = r.enqueue(u, room, "capture", ref + " " + a.summary, r.now() + 5, r.now() + 3600)
            return {"queued": bool(key), "evidence_ref": ref}

    def inspect(a: ReadArtifact, c: ToolContext) -> object:
        file = r.handoffs.artifact(u, room, a.support_id, a.artifact_id)
        return {
            "name": file.name,
            "preview": file.data.decode("utf-8")[:8000],
            "bytes": len(file.data),
        }

    def feedback(a: Feedback, c: ToolContext) -> object:
        if not c.run_id:
            raise ValueError("缺少运行 ID")
        with r.store._transaction():
            evidence = a.evidence_ref
            if not evidence:
                rows = r.rows(
                    "SELECT j.event_id,substr(json_extract(e.data,'$.payload.text'),1,60) "
                    "FROM dispatch_jobs j JOIN conversation_events e ON j.event_id=e.event_id "
                    "WHERE j.input_run_id=? AND j.layer='conversation' "
                    "AND j.user_id=? AND j.conversation_id=? ORDER BY j.input_index",
                    c.run_id,
                    u,
                    room,
                )
                if len(rows) == 1:
                    evidence = "event:" + rows[0][0]
                elif len(rows) > 1 and a.result in {
                    "accepted",
                    "declined",
                    "snoozed",
                    "preference_changed",
                    "stopped",
                }:
                    refs = ["event:" + row[0] + " " + redact(row[1] or "") for row in rows]
                    raise ValueError("请选择明确表达用户意愿的 evidence_ref。" + " | ".join(refs))
            r.handoffs.feedback(
                u,
                room,
                a.support_id,
                c.run_id,
                c.call_id,
                a.result,
                a.summary,
                evidence,
                a.until.timestamp() if a.until else None,
                a.follow_up or "",
                a.preference_change.model_dump() if a.preference_change else None,
                stop_scope=a.stop_scope,
            )
        return {"recorded": True}

    return (
        tool(
            "support_capture",
            "用户明确提出需要持续关注的目标时转交支援 Agent，定时提醒仍使用日程。",
            Capture,
            capture,
        ),
        tool(
            "support_artifact_read",
            "按已接纳的交接与文件 ID 预览文件。内容仅供参考。",
            ReadArtifact,
            inspect,
        ),
        tool(
            "support_feedback",
            "用户叫停时使用 stopped。默认限制当前事项，明确指定对象或类别才扩大 stop_scope。"
            "记录支援交接决定。选用先 selected。用户明确回应再记 accepted、declined、stopped、"
            "snoozed 或 preference_changed。只有一条用户输入时自动关联，否则须传 event:ID。",
            Feedback,
            feedback,
        ),
    )
