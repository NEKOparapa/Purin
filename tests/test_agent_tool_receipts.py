import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from pathlib import Path
from unittest.mock import Mock

import pytest

from purin.agent import (
    AgentContext,
    AgentRunner,
    AssistantMessage,
    Tool,
    ToolCall,
    ToolContext,
    ToolResult,
    ToolResultMessage,
)
from purin.agent.tools.calendar.time_query import TimeQuery
from purin.agent.tools.devices.messaging import device_messaging_tool
from purin.events.core.schedule import ScheduleEntry, due_notification
from purin.events.core.types import Device
from purin.events.storage.repositories.remote_tools import RemoteCallConflict
from purin.events.storage.sqlite import SQLiteStore

SCOPE = {"user_id": "owner", "conversation_id": "chat"}


@pytest.mark.parametrize("expired_by", ["completion", "sweep"])
def test_expired_remote_calls_wake_only_for_new_main_mail(expired_by: str) -> None:
    now = datetime(2026, 12, 1, tzinfo=UTC)
    with SQLiteStore(clock=lambda: now) as store:
        store.register_conversation("chat", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        scope = dict(**SCOPE, device_id="phone")
        wakes = []

        def wake() -> None:
            assert not store._connection.in_transaction
            wakes.append(len(store.list_events("notification", **SCOPE)))

        with store.agent_runs.track("owner", "memory", "maintenance") as origin:
            for run_id in (origin.tool_run_id, "main"):
                store.remote_tools.create(
                    **scope, tool="device_status", arguments={}, timeout_seconds=30,
                    run_id=run_id, call_id="call",
                )
                claim = store.remote_tools.claim(**scope, tools=["device_status"])
                assert claim
                now += timedelta(minutes=2)
                for _ in range(2):
                    if expired_by == "completion":
                        with pytest.raises(RemoteCallConflict):
                            store.remote_tools.complete(
                                **scope, id=claim.id, claim_token=claim.claim_token,
                                status="succeeded", on_main_notification=wake,
                            )
                    else:
                        store.remote_tools.expire(on_main_notification=wake)
                if run_id == origin.tool_run_id:
                    assert not wakes
        assert wakes == [1]


def test_failed_receipt_commit_releases_the_connection_for_other_accounts() -> None:
    with SQLiteStore() as store:
        with pytest.raises(sqlite3.IntegrityError), store._transaction():
            store._connection.execute("PRAGMA defer_foreign_keys=ON")
            store._connection.execute(
                "INSERT INTO agent_tool_receipts(origin_run_id,content) VALUES(404,'{}')"
            )
        store.register_conversation("another-room", "other")
        assert store.get_conversation_user("another-room") == "other"
        assert not store._connection.execute("SELECT 1 FROM agent_tool_receipts").fetchone()


def test_tool_context_uses_only_the_current_run_identity() -> None:
    class Model:
        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            if isinstance(context.messages[-1], ToolResultMessage):
                yield AssistantMessage("done")
            else:
                yield AssistantMessage(tool_calls=(ToolCall("query", "time_query", {}),))

    async def collect(_: TimeQuery, context: ToolContext) -> ToolResult:
        observed.append(context.run_id)
        return ToolResult("done")

    async def exercise() -> None:
        runner = AgentRunner(Model(), tools=(Tool("time_query", "", TimeQuery, collect),))
        await runner.run("first", run_id="background:123")
        await runner.run("second")

    observed: list[str | None] = []
    asyncio.run(exercise())
    assert observed == ["background:123", None]


def test_delayed_results_follow_the_agent_across_runs_and_restart(tmp_path: Path) -> None:
    database = tmp_path / "events.sqlite"
    clock = datetime(2026, 12, 1, tzinfo=UTC)
    with SQLiteStore(database, clock=lambda: clock) as store:
        store.register_conversation("chat", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        messaging = device_messaging_tool(
            store, "owner", "chat", lambda: frozenset({"phone"}), tmp_path, Mock(), lambda: None
        )

        def message(run_id, call_id, **args):
            result = asyncio.run(messaging.execute(
                messaging.parameters.model_validate(args), ToolContext(call_id, 1, run_id)
            ))
            assert not result.is_error, result.content
            return json.loads(result.content)

        with store.agent_runs.track("owner", "memory", "record:import") as memory:
            first = message(
                memory.tool_run_id, "question", action="ask", title="时间", question="几点出发？"
            )
            ignored = message(
                memory.tool_run_id, "skip", action="ask", title="路线", question="走南门吗？"
            )
        with store.agent_runs.track("owner", "perception", "activity") as perception:
            notify = {
                "action": "notify", "title": "出发", "body": "八点", "targets": ["phone"],
                "notify_at": (clock + timedelta(hours=1)).isoformat(),
            }
            booked = message(perception.tool_run_id, "notification", **notify)
            assert message(perception.tool_run_id, "notification", **notify) == booked
            remote = store.remote_tools.create(
                **SCOPE, device_id="phone", tool="device_status", arguments={}, timeout_seconds=30,
                run_id=perception.tool_run_id, call_id="status",
            )

        claim = store.remote_tools.claim(**SCOPE, device_id="phone", tools=["device_status"])
        assert claim and claim.id == remote.id
        with pytest.raises(LookupError):
            store.remote_tools.get(**SCOPE, id=remote.id, reader_run_id=memory.tool_run_id)
        with pytest.raises(LookupError):
            store.remote_tools.get(**SCOPE, id=remote.id, reader_run_id="main-run")
        with store.agent_runs.track("guest", "perception", "activity") as guest:
            with pytest.raises(LookupError):
                store.remote_tools.get(**SCOPE, id=remote.id, reader_run_id=guest.tool_run_id)
            with pytest.raises(LookupError):
                store.questions.create(
                    **SCOPE, run_id=guest.tool_run_id, call_id="other", title="test", question="?"
                )

    with SQLiteStore(database, clock=lambda: clock) as store:
        main_wakeup = Mock()
        for _ in range(2):
            store.questions.answer(**SCOPE, id=first["id"], device_id="phone", answer_text="八点")
            store.questions.dismiss(**SCOPE, id=ignored["id"], device_id="phone")
            store.remote_tools.complete(
                **SCOPE, id=remote.id, device_id="phone", claim_token=claim.claim_token,
                status="succeeded", stdout="phone ready", on_main_notification=main_wakeup,
            )
        main_wakeup.assert_not_called()
        clock += timedelta(hours=1)
        dispatched = store.schedules.dispatch_due_schedules(
            notification_targets=lambda *_: {"phone"}
        )
        assert dispatched == 1
        assert store.schedules.dispatch_due_schedules() == 0
        inbox, _ = store.notifications.list_user_notifications(**SCOPE, device_id="phone")
        assert [item["id"] for item in inbox] == [booked["id"]]
        assert not store.list_events("notification", **SCOPE)
        assert not store._connection.execute("SELECT 1 FROM dispatch_jobs").fetchone()
        with pytest.raises(RuntimeError), store.agent_runs.track(
            "owner", "memory", "maintenance"
        ) as failed:
            _, pending = failed.pending_tool_receipts()
            assert len(pending) == 2
            raise RuntimeError("Retry the run")
        with store.agent_runs.track("owner", "perception", "activity") as reader:
            room, receipts = reader.pending_tool_receipts("chat")
            contents = [json.loads(raw) for raw in receipts]
            assert room == "chat"
            assert reader.pending_tool_receipts("elsewhere") == (None, receipts)
            assert [r["call_id"] for r in contents] == ["status", "notification"]
            assert all(r["conversation_id"] == "chat" for r in contents)
            assert "phone ready" in contents[0]["result"]["text"]
            assert contents[1]["result"]["sent"] == ["phone"]
            assert store.remote_tools.get(
                **SCOPE, id=remote.id, reader_run_id=reader.tool_run_id
            ).stdout == "phone ready"
        with store.agent_runs.track("guest", "memory", "maintenance") as guest:
            assert guest.pending_tool_receipts() == (None, ())
        with store.agent_runs.track("owner", "memory", "maintenance") as retry:
            assert retry.pending_tool_receipts() == (None, pending)
            answer, dismissed = [json.loads(raw) for raw in pending]
            assert answer["channel"] == "record:import"
            assert answer["result"]["answer_text"] == "八点"
            assert dismissed["type"] == "question.dismissed"
        with store.agent_runs.track("owner", "memory", "conversation") as subsequent:
            assert subsequent.pending_tool_receipts() == (None, ())


@pytest.mark.parametrize("dismiss", [False, True])
def test_resolving_a_question_wakes_only_a_new_main_notification(dismiss: bool) -> None:
    with SQLiteStore() as store:
        store.register_conversation("chat", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        wakes = []

        def wake() -> None:
            assert not store._connection.in_transaction
            wakes.append(len(store.list_events("notification", **SCOPE)))

        with store.agent_runs.track("owner", "memory", "maintenance") as run:
            for origin in (run.tool_run_id, "main-run"):
                item = store.questions.create(
                    **SCOPE, run_id=origin, call_id="ask", title="时间", question="几点？",
                )
                for _ in range(2):
                    args = dict(**SCOPE, device_id="phone", id=item.id, on_main_notification=wake)
                    if dismiss:
                        store.questions.dismiss(**args)
                    else:
                        store.questions.answer(**args, answer_text="八点")
        assert wakes == [1]


def test_connector_credential_values_are_removed_from_the_background_transcript() -> None:
    call = ToolCall(
        "save", "ConnectorCredentialSave", {"connectorId": "test", "values": {"custom": "raw"}}
    )
    with SQLiteStore() as store, store.agent_runs.track("owner", "memory", "maintenance") as run:
        run.append(AssistantMessage(tool_calls=(call,)))
        payload, = store._connection.execute("SELECT message FROM agent_run_messages").fetchone()
        recorded = json.loads(payload)["tool_calls"][0]
        assert recorded["arguments"] == {"connectorId": "test", "values": "[敏感信息已隐藏]"}
        assert call.arguments["values"] == {"custom": "raw"}


def test_unclaimed_remote_calls_are_returned_in_order_over_multiple_runs() -> None:
    clock = datetime(2026, 12, 1, tzinfo=UTC)
    with SQLiteStore(clock=lambda: clock) as store:
        store.register_conversation("chat", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        with store.agent_runs.track("owner", "perception", "activity") as origin:
            for index in range(9):
                store.remote_tools.create(
                    **SCOPE, device_id="phone", tool="device_status", arguments={},
                    timeout_seconds=30, run_id=origin.tool_run_id, call_id=str(index),
                )
        clock += timedelta(minutes=1)
        assert store.remote_tools.expire() == 9
        seen = []
        for expected_size in (8, 1, 0):
            with store.agent_runs.track("owner", "perception", "activity") as run:
                _, batch = run.pending_tool_receipts()
                assert len(batch) == expected_size
                seen.extend(json.loads(raw)["call_id"] for raw in batch)
        assert seen == list(map(str, range(9)))
        assert not store.list_events("notification", **SCOPE)


def test_replaying_completed_memory_batch_leaves_ninth_receipt_for_new_work() -> None:
    now = datetime(2026, 12, 1, tzinfo=UTC)
    with SQLiteStore(clock=lambda: now) as store:
        store.register_conversation("chat", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        with store.agent_runs.track("owner", "memory", "conversation") as origin:
            for index in range(9):
                store.remote_tools.create(**SCOPE, device_id="phone", tool="device_status",
                                          arguments={}, timeout_seconds=30,
                                          run_id=origin.tool_run_id, call_id=str(index))
        now += timedelta(minutes=1)
        assert store.remote_tools.expire() == 9

        # Progress outside the model (such as a vault snapshot) can fail after receipt commit.
        for key, expected in (("plan-1", range(8)), ("plan-1", ()), ("plan-2", (8,))):
            with store.agent_runs.track("owner", "memory", "maintenance", batch_key=key) as batch:
                _, raw = batch.pending_tool_receipts()
                assert [json.loads(item)["call_id"] for item in raw] == list(map(str, expected))
                for index in range(len(raw)):
                    store.schedules.create_schedule(
                        **SCOPE, title="follow up", trigger_at=now + timedelta(days=1),
                        run_id=batch.tool_run_id, call_id=f"schedule-{index}",
                    )
        assert len(store.schedules.list_schedules(**SCOPE)[0]) == 9


def test_version_47_pending_notification_keeps_its_main_conversation(tmp_path: Path) -> None:
    database = tmp_path / "old.sqlite"
    due = datetime(2026, 1, 1, tzinfo=UTC)
    entry = ScheduleEntry(id="sch_old", title="旧通知", trigger_at=due, action="notify_device")
    origin = due_notification(entry, **SCOPE)
    schema = files("purin.events.storage")
    with closing(sqlite3.connect(database)) as db, db:
        for script in (
            "schema.sql", "agent_runs.sql", "activity_projections.sql", "perception_run_reads.sql",
        ):
            db.executescript(schema.joinpath(script).read_text("utf-8"))
        db.execute("PRAGMA user_version=47")
        db.execute("INSERT INTO conversations VALUES('chat', 'owner')")
        devices = (
            Device(device_id="phone", user_id="owner"),
            Device(device_id=origin.device_id, user_id="owner", allowed_layers=("notification",)),
        )
        db.executemany(
            "INSERT INTO devices VALUES(?,?,?)",
            [(device.device_id, device.user_id, device.model_dump_json()) for device in devices],
        )
        db.execute(
            "INSERT INTO schedules(id,user_id,conversation_id,title,content,action,trigger_at) "
            "VALUES(?,'owner','chat',?,'到期','notify_device',?)",
            (entry.id, entry.title, due.isoformat()),
        )
        db.execute(
            "INSERT INTO scheduled_notifications(id,schedule_id,user_id,conversation_id,"
            "request_key,fingerprint,targets) VALUES('ntf_old',?,'owner','chat','old','old',?)",
            (entry.id, json.dumps(["phone"])),
        )

    with SQLiteStore(database, clock=lambda: due + timedelta(minutes=1)) as upgraded:
        assert upgraded.schedules.dispatch_due_schedules(notification_targets=lambda *_: {"phone"})
        notice, = upgraded.list_events("notification", **SCOPE)
        assert notice.type == "device_notification.result" and notice.payload["sent"] == ["phone"]
        assert not upgraded._connection.execute("SELECT 1 FROM agent_tool_receipts").fetchone()
