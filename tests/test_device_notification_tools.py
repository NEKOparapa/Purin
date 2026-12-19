"""The three model entry points have distinct payloads and delivery paths."""

import asyncio
import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from purin.agent import ToolContext
from purin.agent.tools.conversation.replies import UserMessageRequest, user_message_tool
from purin.agent.tools.conversation.schedule import (
    DeviceScheduleWriteRequest,
    ScheduleReadRequest,
    ScheduleWriteRequest,
    create_schedule_tools,
)
from purin.agent.tools.devices.messaging import DeviceNotifier, device_notify_tool
from purin.agent.tools.devices.parameters import DeviceNotifyRequest
from purin.events.core.types import Device
from purin.events.storage.sqlite import SQLiteStore

NOW = datetime(2026, 12, 19, 1, tzinfo=UTC)
SCOPE = dict(user_id="u", conversation_id="chat")
PHONE = dict(**SCOPE, device_id="phone")


def bind(store: SQLiteStore, root: Path) -> DeviceNotifier:
    store.register_conversation("chat", "u")
    store.register_device(Device(device_id="phone", user_id="u"))
    return DeviceNotifier(
        store,
        "u",
        "chat",
        lambda: frozenset({"phone"}),
        root,
        lambda *_: pytest.fail("No history lookup"),
    )


def invoke(tool, call_id, **kwargs):
    args = tool.parameters.model_validate(kwargs, strict=True)
    result = asyncio.run(tool.execute(args, ToolContext(call_id, 1, "run")))
    assert not result.is_error, result.content
    return json.loads(result.content)


def test_notification_inputs_are_disjoint() -> None:
    when = "2026-12-19T09:15:00+08:00"
    plan = dict(title="Task", content="Work", trigger_at=when)
    assert ScheduleWriteRequest.model_validate(plan, strict=True).action == "notify_agent"
    device = dict(**plan, action="notify_device", targets=["phone"])
    assert DeviceScheduleWriteRequest.model_validate(device, strict=True).action == "notify_device"
    with pytest.raises(ValidationError):
        DeviceScheduleWriteRequest.model_validate(dict(plan, action="notify_agent"))
    with pytest.raises(ValidationError):
        ScheduleReadRequest.model_validate(dict(id="sch", action="notify_device"))
    for change in [
        dict(action="notify_agent"),
        dict(targets=[]),
        dict(targets=["phone", "phone"]),
        dict(trigger_at="2026-12-19T09:15:00"),
        dict(expires_at=when),
        dict(content=" "),
        dict(body="Hello"),
        dict(question="Ready?"),
    ]:
        with pytest.raises(ValidationError):
            ScheduleWriteRequest.model_validate(device | change, strict=True)
    with pytest.raises(ValidationError):
        ScheduleWriteRequest.model_validate(dict(plan, action="notify_device"))
    for key in ("trigger_at", "notify_at", "question", "action"):
        with pytest.raises(ValidationError):
            DeviceNotifyRequest.model_validate(
                dict(title="Hi", body="Text", targets=["phone"], **{key: when})
            )
    for extra in (dict(targets=["phone"]), dict(options=["Yes", "Yes"]), dict(allow_custom=False)):
        with pytest.raises(ValidationError):
            UserMessageRequest.model_validate(
                dict(action="ask", title="Hi", question="Ready?", **extra)
            )


def test_immediate_notification_is_durable_and_never_scheduled(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        notify = device_notify_tool(bind(store, tmp_path))
        path = tmp_path / "result.txt"
        path.write_bytes(b"ready")
        request = dict(title="Done", targets=["phone"], attachments=[path.name])
        sent = invoke(notify, "send", **request)
        assert sent["status"] == "sent"
        assert "schedule_id" not in sent
        path.unlink()
        assert invoke(notify, "send", **request) == sent
        other = notify.parameters.model_validate(dict(request, title="Changed"))
        assert asyncio.run(notify.execute(other, ToolContext("send", 1, "run"))).is_error
        expired = DeviceNotifyRequest(title="Old", body="Missed", targets=["phone"], expires_at=NOW)
        assert asyncio.run(notify.execute(expired, ToolContext("old", 1, "run"))).is_error
        items, _ = store.notifications.list_user_notifications(**PHONE)
        assert [i["id"] for i in items] == [sent["id"]]
        _, rowid = store.notifications.notification_file(
            **PHONE, notification_id=sent["id"], file_id=items[0]["attachments"][0]["id"]
        )
        assert store.notifications.read_notification_chunk(rowid, 0, 5) == b"ready"
        assert store.schedules.list_schedules(**SCOPE) == ([], None)
        assert not store.list_events("notification", user_id="u")


def test_reminder_read_filter_edit_cancel_and_dispatch(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        notifier = bind(store, tmp_path)
        read, write, edit = create_schedule_tools(store, "chat", "Asia/Shanghai", notifier=notifier)
        task = invoke(write, "work", title="Check", trigger_at="2026-12-19T09:01:00+08:00")
        assert task["item"]["action"] == "notify_agent"
        plan = dict(
            action="notify_device",
            title="Meeting",
            content="Join now",
            trigger_at="2026-12-19T09:02:00+08:00",
            targets=["phone"],
            expires_at="2026-12-19T09:15:00+08:00",
        )
        first = invoke(write, "remind", **plan)
        assert invoke(write, "remind", **plan) == first
        sid = first["schedule_id"]
        assert first["item"]["id"] == sid != first["notification_id"]
        second_plan = dict(plan, trigger_at="2026-12-19T09:04:00+08:00")
        second = invoke(write, "cancel", **second_plan)
        page = invoke(read, "first", action="notify_device", limit=1)
        assert [r["id"] for r in page["items"]] == [sid]
        page = invoke(read, "next", action="notify_device", cursor=page["next_cursor"], limit=1)
        assert [r["id"] for r in page["items"]] == [second["schedule_id"]]
        assert page["next_cursor"] is None
        invoke(edit, "delete", id=second["schedule_id"], delete=True)
        assert invoke(write, "cancel", **second_plan)["delivery_status"] == "cancelled"
        invoke(
            edit,
            "change",
            id=sid,
            title="Call",
            trigger_at="2026-12-19T09:05:00+08:00",
            content="Dial now",
        )
        item = invoke(read, "detail", id=sid)["item"]
        assert item["targets"] == ["phone"]
        assert item["notification_id"] == first["notification_id"]
        assert item["delivery_status"] == "scheduled"
        assert item["trigger_at"] == "2026-12-19T09:05:00+08:00"
        now += timedelta(minutes=4)

        def targets(*_):
            return ("phone",)

        assert store.schedules.dispatch_due_schedules(notification_targets=targets) == 1
        assert store.notifications.list_user_notifications(**PHONE) == ([], None)
        now += timedelta(minutes=1)
        assert store.schedules.dispatch_due_schedules(notification_targets=targets) == 1
        assert store.schedules.dispatch_due_schedules(notification_targets=targets) == 0
        items, _ = store.notifications.list_user_notifications(**PHONE)
        assert [(i["title"], i["body"]) for i in items] == [("Call", "Dial now")]
        assert invoke(read, "after", id=sid)["item"]["delivery_status"] == "sent"
        events = store.list_events("notification", user_id="u")
        assert [e.type for e in events] == ["schedule.due", "device_notification.result"]


def test_existing_reminder_replay_and_unbound_device(tmp_path: Path) -> None:
    now = NOW
    due = NOW + timedelta(minutes=1)
    # The old notification tool saved a key based on run and call id, and hashed notify_at.
    previous = dict(
        title="Standup",
        body="Join",
        targets=["phone"],
        attachments=[],
        notify_at="2026-12-19T01:01:00Z",
        expires_at=None,
    )
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        bind(store, tmp_path)
        saved = store.schedules.schedule_notification(
            **SCOPE,
            title="Standup",
            body="Join",
            targets=("phone",),
            files=[],
            notify_at=due,
            expires_at=None,
            request_key='["run","old"]',
            fingerprint=hashlib.sha256(json.dumps(previous, sort_keys=True).encode()).hexdigest(),
        )
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        notifier = DeviceNotifier(
            store, "u", "chat", frozenset, tmp_path, lambda *_: pytest.fail("Unexpected lookup")
        )
        read, write, _ = create_schedule_tools(store, "chat", "UTC", notifier=notifier)
        replay = invoke(
            write,
            "old",
            action="notify_device",
            title="Standup",
            content="Join",
            targets=["phone"],
            trigger_at=previous["notify_at"],
        )
        assert replay["schedule_id"] == saved["schedule_id"]
        assert replay["notification_id"] == saved["id"]
        now = due
        assert store.schedules.dispatch_due_schedules(notification_targets=lambda *_: ()) == 1
        assert (
            invoke(read, "status", id=saved["schedule_id"])["item"]["delivery_status"] == "failed"
        )
        assert store.notifications.list_user_notifications(**PHONE) == ([], None)


@pytest.mark.parametrize("dismiss", [True, False])
def test_user_question_returns_to_the_asking_conversation(tmp_path: Path, dismiss: bool) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        bind(store, tmp_path)
        ask = user_message_tool(store, "chat", lambda: "phone")
        args = dict(
            action="ask",
            title="Dates",
            question="Which days?",
            options=["Mon", "Tue"],
            multi_select=True,
            allow_custom=False,
        )
        asked = invoke(ask, "ask", **args)
        assert asked["status"] == "pending"
        assert invoke(ask, "ask", **args) == asked
        assert store.schedules.list_schedules(**SCOPE) == ([], None)
        assert store.notifications.list_user_notifications(**PHONE) == ([], None)
        if dismiss:
            store.questions.dismiss(**PHONE, id=asked["id"])
        else:
            store.questions.answer(**PHONE, id=asked["id"], selected_options=["Mon", "Tue"])
        (event,) = store.list_events("notification", user_id="u")
        assert event.source_id == "user_message"
        assert event.correlation_id == asked["id"]
        assert event.type == ("question.dismissed" if dismiss else "question.answered")
