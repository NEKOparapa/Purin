"""定时任务及其原子事件投递。"""

import json
from contextlib import AbstractContextManager, nullcontext
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

from purin.events.core.schedule import (
    AgentRole,
    ScheduleAction,
    ScheduleEntry,
    ScheduleStatus,
    due_notification,
    next_slot,
)
from purin.events.core.support import Daily, Once, Rule, daily_slots, evaluate
from purin.events.core.types import (
    Device,
)
from purin.events.storage import notifications, scheduled_notifications, schedules
from purin.events.storage.read_snapshot import read_snapshot
from purin.events.storage.repositories.support import instant as as_instant

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


_GRACE_SECONDS = 600


class ScheduleStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def _write(self) -> AbstractContextManager[None]:
        # Support previews and commits already own an atomic transaction.
        return (
            nullcontext() if self._store._connection.in_transaction else self._store._transaction()
        )

    def _check_agent(self, entry: ScheduleEntry, user: str, room: str) -> None:
        self._store._check_scope(room, user)
        event = due_notification(entry, user, room)
        self._store._check_event_size(event)
        now = self._store.now_utc()
        if entry.until_at and entry.trigger_at >= entry.until_at:
            raise ValueError("截止前没有可执行的日程")
        if entry.recipient == "support" or entry.created_by == "support":
            r = self._store.support
            if not r.active(user):
                raise ValueError("支援 Agent 未启用或已暂停")
            if entry.trigger_at <= now:
                raise ValueError("PAST_SLOT 请指定未来的执行时间")
            if entry.recipient == "main" and r.cfg.mode != "proactive":
                raise ValueError("当前模式不能安排主 Agent 工作")
            if r.one(
                "SELECT 1 FROM schedules WHERE user_id=? AND conversation_id=? "
                "AND id!=? AND recipient=? AND triggered_at IS NULL AND title=? AND content=? "
                "AND trigger_at=? AND daily_time IS ? AND weekdays IS ?",
                user,
                room,
                entry.id,
                entry.recipient,
                entry.title,
                entry.content,
                schedules.stamp(entry.trigger_at),
                entry.daily_time,
                json.dumps(entry.weekdays) if entry.weekdays else None,
            ):
                raise ValueError("DUPLICATE 已有相同日程")
            if (
                entry.created_by == "support"
                and r.fetch(
                    "SELECT count(*) FROM schedules WHERE user_id=? AND created_by='support' "
                    "AND id!=? AND triggered_at IS NULL",
                    user,
                    entry.id,
                )[0]
                >= r.cfg.max_rules
            ):
                raise ValueError("支援日程数量已达上限")

    def _first_slot(
        self, trigger_at: datetime | None, daily_time: str | None, weekdays: list[int] | None
    ) -> datetime:
        if (trigger_at is None) == (daily_time is None) or (
            weekdays is not None and not daily_time
        ):
            raise ValueError("单次用 trigger_at，重复用 daily_time 和可选的 weekdays")
        if daily_time:
            if weekdays is not None and not weekdays:
                raise ValueError("weekdays 不能为空")
            trigger_at = next_slot(
                daily_time, weekdays, self._store.now_utc(), ZoneInfo(self._store.timezone)
            )
        assert trigger_at is not None
        return trigger_at

    def create_schedule(
        self,
        *,
        user_id: str,
        conversation_id: str,
        title: str,
        trigger_at: datetime | None = None,
        content: str = "",
        action: Literal["notify_agent"] = "notify_agent",
        run_id: str | None = None,
        call_id: str | None = None,
        recipient: AgentRole = "main",
        created_by: AgentRole = "main",
        daily_time: str | None = None,
        weekdays: list[int] | None = None,
        until_at: datetime | None = None,
        schedule_id: str | None = None,
    ) -> ScheduleEntry:
        trigger_at = self._first_slot(trigger_at, daily_time, weekdays)
        entry = ScheduleEntry(
            id=schedule_id or f"sch_{uuid4().hex}",
            title=title,
            content=content,
            trigger_at=trigger_at,
            action=action,
            recipient=recipient,
            created_by=created_by,
            daily_time=daily_time,
            weekdays=sorted(weekdays) if weekdays else None,
            until_at=until_at,
        )
        if action != "notify_agent":
            raise ValueError("定时设备通知需通过 schedule_notification 保存目标及附件")
        with self._write():
            resource = self._store.agent_runs.action_resource(
                user_id,
                run_id,
                call_id,
                (
                    "schedule.create",
                    conversation_id,
                    entry.model_dump(mode="json", exclude={"id", "trigger_at"}),
                    daily_time or schedules.stamp(entry.trigger_at),
                ),
                entry.id,
            )
            if resource != entry.id:
                return entry.model_copy(update={"id": resource})
            self._check_agent(entry, user_id, conversation_id)
            self._insert(entry, user_id, conversation_id)
        return entry

    def _insert(
        self,
        entry: ScheduleEntry,
        user_id: str,
        conversation_id: str,
    ) -> None:
        notification = due_notification(entry, user_id, conversation_id)
        self._store._check_scope(conversation_id, user_id)
        self._store._register_device(
            Device(
                device_id=notification.device_id, user_id=user_id, allowed_layers=("notification",)
            )
        )
        self._store._connection.execute(
            "INSERT INTO schedules(id,user_id,conversation_id,title,content,action,trigger_at,"
            "created_by,recipient,daily_time,weekdays,until_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                entry.id,
                user_id,
                conversation_id,
                entry.title,
                entry.content,
                entry.action,
                schedules.stamp(entry.trigger_at),
                entry.created_by,
                entry.recipient,
                entry.daily_time,
                json.dumps(entry.weekdays) if entry.weekdays else None,
                schedules.stamp(entry.until_at) if entry.until_at else None,
            ),
        )

    def previous_notification(
        self, user: str, conversation: str, key: str, fingerprint: str
    ) -> scheduled_notifications.NotificationReceipt | None:
        return scheduled_notifications.previous(
            self._store._connection, user, conversation, key, fingerprint
        )

    def schedule_notification(
        self,
        *,
        user_id: str,
        conversation_id: str,
        notify_at: datetime | None = None,
        daily_time: str | None = None,
        weekdays: list[int] | None = None,
        until_at: datetime | None = None,
        title: str,
        body: str,
        targets: tuple[str, ...],
        expires_at: datetime | None,
        files: list[notifications.FileSnapshot],
        request_key: str,
        fingerprint: str,
        tool_run_id: str | None = None,
        tool_call_id: str | None = None,
    ) -> scheduled_notifications.NotificationReceipt:
        with self._store._transaction():
            return self._schedule_notification(
                user_id=user_id,
                conversation_id=conversation_id,
                notify_at=notify_at,
                daily_time=daily_time,
                weekdays=weekdays,
                until_at=until_at,
                title=title,
                body=body,
                targets=targets,
                expires_at=expires_at,
                files=files,
                request_key=request_key,
                fingerprint=fingerprint,
                tool_run_id=tool_run_id,
                tool_call_id=tool_call_id,
            )

    def _schedule_notification(
        self,
        *,
        user_id: str,
        conversation_id: str,
        notify_at: datetime | None = None,
        daily_time: str | None = None,
        weekdays: list[int] | None = None,
        until_at: datetime | None = None,
        title: str,
        body: str,
        targets: tuple[str, ...],
        expires_at: datetime | None,
        files: list[notifications.FileSnapshot],
        request_key: str,
        fingerprint: str,
        tool_run_id: str | None = None,
        tool_call_id: str | None = None,
    ) -> scheduled_notifications.NotificationReceipt:
        self._store.agent_runs.tool_origin(user_id, tool_run_id)
        previous = self.previous_notification(user_id, conversation_id, request_key, fingerprint)
        if previous is not None:
            return previous
        notify_at = self._first_slot(notify_at, daily_time, weekdays)
        if expires_at is not None and (expires_at <= self._store._now() or expires_at <= notify_at):
            raise ValueError("过期时间须晚于通知时间和当前时间")
        entry = ScheduleEntry(
            id=f"sch_{uuid4().hex}",
            title=title,
            content=body,
            trigger_at=notify_at,
            daily_time=daily_time,
            weekdays=sorted(weekdays) if weekdays else None,
            until_at=until_at,
            action="notify_device",
            recipient=None,
        )
        self._insert(entry, user_id, conversation_id)
        receipt = scheduled_notifications.save(
            self._store._connection,
            entry,
            user_id,
            conversation_id,
            request_key,
            fingerprint,
            targets,
            expires_at,
            files,
            tool_run_id,
            tool_call_id,
        )
        scheduled_notifications.validate_plan(
            self._store._connection,
            entry,
            user_id,
            conversation_id,
            self._store._check_event_size,
        )
        return receipt

    def get_schedule(self, *, user_id: str, conversation_id: str, id: str) -> ScheduleEntry:
        self._store._check_scope(conversation_id, user_id)
        row = self._store._connection.execute(
            f"SELECT {schedules.FIELDS} FROM schedules "
            "WHERE user_id=? AND conversation_id=? AND id=?",
            (user_id, conversation_id, id),
        ).fetchone()
        if row is None:
            raise LookupError("找不到这条日程")
        return ScheduleEntry.model_validate(dict(row))

    @staticmethod
    def _check_edit(entry: ScheduleEntry, actor: str, revision: int | None) -> None:
        if revision is not None and entry.revision != revision:
            raise ValueError("VERSION_CONFLICT 日程已变化，请重新查询")
        if actor == "support" and (entry.action != "notify_agent" or entry.created_by != "support"):
            raise ValueError("支援 Agent 只能修改自己安排的工作")
        if actor != "user" and entry.paused_by == "user":
            raise ValueError("USER_LOCKED 用户已暂停这条安排")

    def update_schedule(
        self,
        *,
        user_id: str,
        conversation_id: str,
        id: str,
        title: str | None = None,
        content: str | None = None,
        trigger_at: datetime | None = None,
        action: ScheduleAction | None = None,
        recipient: AgentRole | None = None,
        daily_time: str | None = None,
        weekdays: list[int] | None = None,
        until_at: datetime | None = None,
        pause: bool | None = None,
        actor: str = "main",
        expected_version: int | None = None,
    ) -> ScheduleEntry:
        with self._write():
            before = self.get_schedule(user_id=user_id, conversation_id=conversation_id, id=id)
            self._check_edit(before, actor, expected_version)
            if before.triggered_at is not None:
                raise ValueError("已触发的日程无法修改")
            if action is not None and action != before.action:
                raise ValueError("无法更改日程的投递方式")
            changes = dict(
                title=title,
                content=content,
                recipient=recipient,
                daily_time=daily_time,
                weekdays=weekdays,
                until_at=until_at,
                trigger_at=trigger_at,
            )
            if not any(v is not None for v in changes.values()) and pause is None and not action:
                raise ValueError("请指定要修改的日程字段")
            if before.action == "notify_device" and recipient is not None:
                raise ValueError("设备提醒不能指定 Agent")
            data = before.model_dump()
            data.update({k: v for k, v in changes.items() if v is not None})
            if trigger_at is not None:
                if daily_time or weekdays is not None:
                    raise ValueError("单次与重复时间不能同时填写")
                data.update(daily_time=None, weekdays=None)
            elif daily_time or weekdays is not None or (pause is False and before.daily_time):
                if not data["daily_time"] or weekdays == []:
                    raise ValueError("请指定 daily_time 及有效的 weekdays")
                data["weekdays"] = sorted(data["weekdays"]) if data["weekdays"] else None
                data["trigger_at"] = next_slot(
                    data["daily_time"],
                    data["weekdays"],
                    self._store.now_utc(),
                    ZoneInfo(self._store.timezone),
                )
            if pause is not None:
                data.update(
                    paused_by=actor if pause else None, status="paused" if pause else "scheduled"
                )
                if not pause and data["trigger_at"] <= self._store.now_utc():
                    raise ValueError("已错过执行时间，请重新指定时间")
            entry = ScheduleEntry.model_validate(dict(data, revision=before.revision + 1))
            if entry.action == "notify_device":
                scheduled_notifications.validate_plan(
                    self._store._connection,
                    entry,
                    user_id,
                    conversation_id,
                    self._store._check_event_size,
                )
            elif not pause:
                self._check_agent(entry, user_id, conversation_id)
            self._store._connection.execute(
                "UPDATE schedules SET title=?,content=?,trigger_at=?,recipient=?,daily_time=?,"
                "weekdays=?,until_at=?,revision=?,paused_by=? WHERE id=?",
                (
                    entry.title,
                    entry.content,
                    schedules.stamp(entry.trigger_at),
                    entry.recipient,
                    entry.daily_time,
                    json.dumps(entry.weekdays) if entry.weekdays else None,
                    schedules.stamp(entry.until_at) if entry.until_at else None,
                    entry.revision,
                    entry.paused_by,
                    id,
                ),
            )
            return entry

    def delete_schedule(
        self,
        *,
        user_id: str,
        conversation_id: str,
        id: str,
        actor: str = "main",
        expected_version: int | None = None,
    ) -> ScheduleEntry:
        with self._write():
            entry = self.get_schedule(user_id=user_id, conversation_id=conversation_id, id=id)
            self._check_edit(entry, actor, expected_version)
            self._store._connection.execute("DELETE FROM schedules WHERE id=?", (id,))
            return entry

    def control(self, user: str, room: str, sid: str, revision: int, op: str) -> None:
        """Only an administrator can release an administrator pause."""
        with self._write():
            entry = self.get_schedule(user_id=user, conversation_id=room, id=sid)
            self._check_edit(entry, "user", revision)
            if (
                (entry.action != "notify_agent" and not entry.daily_time)
                or entry.triggered_at
                or op not in {"pause", "resume", "retire"}
            ):
                raise ValueError("只能管理未结束的工作安排或周期提醒")
            if op == "retire":
                if entry.action == "notify_device":
                    scheduled_notifications.finish(self._store._connection, entry.id, "cancelled")
                self._store._connection.execute(
                    "UPDATE schedules SET triggered_at=?,paused_by=NULL,last_result='retired',"
                    "revision=revision+1 WHERE id=?",
                    (schedules.stamp(self._store.now_utc()), sid),
                )
            else:
                self.update_schedule(
                    user_id=user, conversation_id=room, id=sid, pause=op == "pause", actor="user"
                )
            if op != "resume":
                self._store._connection.execute(
                    "UPDATE dispatch_jobs SET status='expired' WHERE status='queued' AND job_id IN "
                    "(SELECT candidate FROM schedule_runs WHERE user_id=? AND schedule_id=?)",
                    (user, sid),
                )

    def list_schedules(
        self,
        *,
        user_id: str,
        conversation_id: str,
        start: datetime | None = None,
        end: datetime | None = None,
        status: ScheduleStatus | None = None,
        action: ScheduleAction | None = None,
        recipient: AgentRole | None = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> tuple[list[ScheduleEntry], str | None]:
        self._store._check_scope(conversation_id, user_id)
        return schedules.list_entries(
            self._store._connection,
            user_id,
            conversation_id,
            start,
            end,
            status,
            limit,
            cursor,
            action=action,
            recipient=recipient,
        )

    def notification_details(
        self, user: str, conversation: str, schedule_id: str
    ) -> dict[str, object]:
        row = self._store._connection.execute(
            "SELECT id,targets,expires_at,status FROM scheduled_notifications "
            "WHERE user_id=? AND conversation_id=? AND schedule_id=?",
            (user, conversation, schedule_id),
        ).fetchone()
        if row is None:
            raise LookupError("找不到这条设备通知")
        return {
            "notification_id": row["id"],
            "targets": json.loads(row["targets"]),
            "expires_at": row["expires_at"],
            "delivery_status": row["status"],
        }

    def calendar_page(
        self,
        *,
        user_id: str,
        conversation_id: str,
        start: datetime,
        end: datetime,
        limit: int,
        cursor: str | None,
        inbox_device: str | None,
    ) -> tuple[list[tuple[ScheduleEntry, notifications.NotificationItem | None]], str | None]:
        db = self._store._connection
        with read_snapshot(db):
            self._store._check_scope(conversation_id, user_id)
            entries, next_cursor = schedules.list_entries(
                db, user_id, conversation_id, start, end, None, limit, cursor, inbox_device
            )
            now = schedules.stamp(self._store._now())
            rows = []
            for entry in entries:
                notice = None
                if inbox_device is not None and entry.action == "notify_device":
                    notice = notifications.calendar_item(
                        db, (inbox_device, user_id, conversation_id), entry, now
                    )
                rows.append((entry, notice))
            return rows, next_cursor

    def _reply_device(self, user: str, room: str) -> str | None:
        r = self._store.support
        recent = r.one(
            "SELECT coalesce(json_extract(data,'$.reply_device_id'),"
            "json_extract(data,'$.device_id')) "
            "FROM conversation_events WHERE user_id=? AND conversation_id=? "
            "ORDER BY seq DESC LIMIT 1",
            user,
            room,
        )
        devices = {
            row[0]: row[1]
            for row in r.rows(
                "SELECT device_id,digest IS NOT NULL FROM http_device_credentials WHERE "
                "json_extract(binding,'$.user_id')=? "
                "AND json_extract(binding,'$.conversation_id')=?",
                user,
                room,
            )
        }
        if recent and devices.get(recent[0], True):
            return str(recent[0])
        active = [device for device, enabled in devices.items() if enabled]
        return str(active[0]) if len(active) == 1 else None

    def support_only(self, run: str) -> bool:
        # Only support-to-main calendar occurrences store a dispatch job as candidate.
        return (
            self._store.support.one(
                "SELECT 1 FROM schedule_runs WHERE candidate=? AND NOT EXISTS("
                "SELECT 1 FROM dispatch_jobs j WHERE j.input_run_id=? AND NOT EXISTS("
                "SELECT 1 FROM schedule_runs s WHERE s.candidate=j.job_id))",
                run,
                run,
            )
            is not None
        )

    def allow_tool(self, run: str, name: str) -> bool:
        if not self.support_only(run):
            return True
        if name in {"user_message", "device_notify"}:
            return self.allow_contact(run)
        return name in {
            "user_inbox_read",
            "event_query",
            "end_session",
            "time_query",
            "schedule_read",
            "calendar_query",
            "device_statuses",
        }

    def allow_contact(self, run: str, *, reserve: bool = False) -> bool:
        if not self.support_only(run):
            return True
        r = self._store.support
        row = r.fetch("SELECT user_id,expires FROM schedule_runs WHERE candidate=?", run)
        user = row["user_id"]
        if not r.active(user) or r.cfg.mode != "proactive" or row["expires"] <= r.now():
            return False
        clock = self._store.now_utc().astimezone(r.zone).strftime("%H:%M")
        quiet = r.cfg.quiet_hours
        if quiet.start <= clock < quiet.end or (
            quiet.start > quiet.end and (clock >= quiet.start or clock < quiet.end)
        ):
            return False
        if r.one("SELECT 1 FROM outputs WHERE job_id=? AND text!=''", run):
            return True
        if (r.state(user)["last_contact"] or 0) + r.cfg.min_contact_interval_s > r.now():
            return False
        if reserve:
            r.bump(user, "contacts")
            r.db.execute("UPDATE support_state SET last_contact=? WHERE user_id=?", (r.now(), user))
        return True

    def _slots(self, entry: ScheduleEntry, now: datetime) -> tuple[datetime, datetime | None]:
        zone = ZoneInfo(self._store.timezone)
        slot = entry.trigger_at
        nxt = None
        if entry.daily_time:
            # Skip a backlog after downtime. At most the most recent occurrence is eligible.
            pattern = Daily(
                kind="daily",
                local_time=entry.daily_time,
                weekdays=entry.weekdays or list(range(1, 8)),
            )
            recent = daily_slots(pattern, now - timedelta(days=15), now, zone)
            if recent:
                slot = max(slot, recent[-1])
            nxt = next_slot(entry.daily_time, entry.weekdays, now, zone)
            if entry.until_at and nxt >= entry.until_at:
                nxt = None
        return slot, nxt

    def _device_due(
        self,
        entry: ScheduleEntry,
        user: str,
        room: str,
        now: datetime,
        targets: scheduled_notifications.NotificationTargets,
    ) -> None:
        db = self._store._connection
        slot, nxt = self._slots(entry, now)
        plan = db.execute(
            "SELECT * FROM scheduled_notifications WHERE schedule_id=?", (entry.id,)
        ).fetchone()
        if nxt and plan["expires_at"] and schedules.stamp(nxt) >= plan["expires_at"]:
            nxt = None
        if entry.until_at and now >= entry.until_at:
            outcome = "expired"
        elif entry.daily_time and now >= slot + timedelta(seconds=_GRACE_SECONDS):
            outcome = "stale"
        else:
            event = scheduled_notifications.dispatch(
                db,
                entry.model_copy(update={"trigger_at": slot}),
                user,
                room,
                now,
                targets,
                plan,
                repeat=nxt is not None,
            )
            self._store.agent_runs.deliver_tool_receipt(
                user, plan["tool_run_id"], plan["tool_call_id"], event
            )
            outcome = str(event.payload["status"])
        if not nxt:
            scheduled_notifications.finish(
                db, entry.id, "failed" if outcome in ("expired", "stale") else outcome
            )
        self._advance(entry, now, slot, nxt, outcome)

    def _agent_due(
        self, entry: ScheduleEntry, user: str, room: str, now: datetime, legacy: str | None
    ) -> None:
        r = self._store.support
        slot, nxt = self._slots(entry, now)
        involves_support = entry.recipient == "support" or entry.created_by == "support"
        deadline = slot.timestamp() + _GRACE_SECONDS
        outcome = "queued"
        if entry.until_at and now >= entry.until_at:
            outcome = "expired"
        elif involves_support and not r.active(user):
            outcome = "disabled"
        elif involves_support and legacy:
            old = json.loads(legacy)["original"]
            spec = Rule.model_validate_json(old["spec"])
            last = r.one(
                "SELECT max(created) FROM schedule_runs WHERE schedule_id=? "
                "AND outcome IN ('queued','observed')",
                entry.id,
            )
            prev = last[0] if last and last[0] else old["last_hit"]
            # Preserve legacy grace periods and local windows when the time is edited.
            spec = spec.model_copy(
                update={
                    "on": Once(kind="at", at=slot),
                    "expires_at": entry.until_at or spec.expires_at,
                }
            )
            reason = evaluate(
                spec, now, zone=r.zone, slot=slot, last_hit=as_instant(prev) if prev else None
            )
            if reason != "candidate":
                outcome = reason
            deadline = slot.timestamp() + spec.grace_s
        elif (involves_support or entry.daily_time) and now.timestamp() >= deadline:
            outcome = "stale"
        if entry.until_at:
            deadline = min(deadline, entry.until_at.timestamp())
        ref = None
        when = slot.astimezone(r.zone).isoformat()
        details = {
            "time": when,
            "question": entry.title,
            "content": entry.content if entry.recipient == "support" else "",
            "created_by": entry.created_by,
            "schedule_id": entry.id,
        }
        if outcome == "queued":
            if involves_support and r.cfg.mode == "observe":
                outcome = "observed"
            elif entry.recipient == "support":
                ref = r.enqueue(user, room, "schedule", entry.title, r.now(), deadline)
            elif involves_support and r.cfg.mode != "proactive":
                outcome = "disabled"
            else:
                event = due_notification(entry.model_copy(update={"trigger_at": slot}), user, room)
                if involves_support:
                    deadline = min(
                        entry.until_at.timestamp() if entry.until_at else float("inf"),
                        r.now() + 86400,
                    )
                    event = event.model_copy(
                        update={
                            "expires_at": as_instant(deadline),
                            "reply_device_id": self._reply_device(user, room),
                        }
                    )
                    r.bump(user, "main_wakes")
                receipt = self._store._append_event(event)
                if involves_support:
                    ref = receipt.job_id
        if involves_support:
            r.bump(user, outcome, entry.id, entry.revision)
            r.db.execute("UPDATE support_state SET last_match=? WHERE user_id=?", (r.now(), user))
        r.db.execute(
            "INSERT INTO schedule_runs VALUES(?,?,?,?,?,?,?,?,?)",
            (
                user,
                entry.id,
                entry.revision,
                schedules.stamp(slot),
                ref,
                r.now(),
                deadline,
                outcome,
                json.dumps(details, ensure_ascii=False),
            ),
        )
        self._advance(entry, now, slot, nxt, outcome)

    def _advance(
        self,
        entry: ScheduleEntry,
        now: datetime,
        slot: datetime,
        nxt: datetime | None,
        outcome: str,
    ) -> None:
        self._store._connection.execute(
            "UPDATE schedules SET trigger_at=?,triggered_at=?,last_result=? WHERE id=?",
            (
                schedules.stamp(nxt or slot),
                None if nxt else schedules.stamp(now),
                outcome,
                entry.id,
            ),
        )

    def has_due_schedules(self) -> bool:
        self._store._ensure_open()
        return (
            self._store._connection.execute(
                "SELECT 1 FROM schedules WHERE triggered_at IS NULL "
                "AND paused_by IS NULL AND trigger_at<=? LIMIT 1",
                (schedules.stamp(self._store._now()),),
            ).fetchone()
            is not None
        )

    def dispatch_due_schedules(
        self,
        *,
        limit: int = 32,
        owner_id: str | None = None,
        notification_targets: scheduled_notifications.NotificationTargets = lambda _u, _c: (),
    ) -> int:
        """Commit due notifications, their dispatch jobs and calendar state in one transaction."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Schedule dispatch limit must be between 1 and 100")
        if not self.has_due_schedules():
            return 0
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            instant = self._store._now()
            now = schedules.stamp(instant)
            rows = self._store._connection.execute(
                f"SELECT user_id,conversation_id,legacy,{schedules.FIELDS} FROM schedules "
                "WHERE triggered_at IS NULL AND paused_by IS NULL "
                "AND trigger_at<=? ORDER BY trigger_at,id LIMIT ?",
                (now, limit),
            ).fetchall()
            for row in rows:
                fields = dict(row)
                user_id, conversation_id = fields.pop("user_id"), fields.pop("conversation_id")
                legacy = fields.pop("legacy")
                entry = ScheduleEntry.model_validate(fields)
                if entry.action == "notify_device":
                    self._device_due(entry, user_id, conversation_id, instant, notification_targets)
                else:
                    self._agent_due(entry, user_id, conversation_id, instant, legacy)
            return len(rows)
