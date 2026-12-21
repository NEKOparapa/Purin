"""Exercise the same role through multiple wake paths with isolated accounts and a fake model."""

import asyncio
from datetime import UTC, datetime, timedelta
from functools import partial

from purin.agent import AgentRunner, AssistantMessage, ToolCall, ToolContext, ToolResultMessage
from purin.agent.tools.devices import DeviceToolBindings
from purin.agent.tools.registry import create_background_tools, create_conversation_tools
from purin.config.models import MemorySettings, PerceptionAgentSettings, SupportAgentSettings
from purin.events.core.types import Device, EventInput
from purin.events.ingress import EventGateway
from purin.events.integrations.connectors import ConnectorManager
from purin.events.integrations.devices import DeviceCapabilities
from purin.events.runtime.memory_agent import MEMORY_SYSTEM_PROMPT
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.runtime.scheduler import RunScheduler
from purin.events.runtime.support_worker import SupportWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


def test_main_tools_and_delivery_on_nighttime_support_wakes(tmp_path):
    # Two back-to-back support jobs at 23:00 local time, with an older settings file.
    now = datetime(2026, 12, 21, 15, tzinfo=UTC)
    cfg = SupportAgentSettings.model_validate(
        {
            "quiet_hours": {"start": "22:30", "end": "08:00"},
            "min_contact_interval_s": 10800,
        }
    )
    assert cfg == SupportAgentSettings()
    captured = []

    class Model:
        async def stream(self, context):
            captured.append(context)
            if len(captured) == 4:
                yield AssistantMessage(
                    tool_calls=(
                        ToolCall(
                            "m",
                            "user_message",
                            {
                                "action": "reply",
                                "messages": ["工具回复"],
                                "end_turn": True,
                            },
                        ),
                    ),
                    finish_reason="tool_calls",
                )
            else:
                yield AssistantMessage("直接回复")

    async def run(db):
        nonlocal now
        gateway = EventGateway(db)
        gateway.register_device(Device(device_id="pc", user_id="u"))
        gateway.register_conversation("room", "u")
        db.support.configure(cfg, {"u"})

        def no_attachments(*args):
            raise LookupError("No test attachments")

        tools = create_conversation_tools(
            db,
            "room",
            timezone=db.timezone,
            workspace=tmp_path,
            vault=None,
            reply_device_id=lambda: "pc",
            devices=DeviceToolBindings([], DeviceCapabilities(), no_attachments),
            connectors=ConnectorManager(),
        )
        async with RunScheduler(gateway, lambda _: AgentRunner(Model(), tools=tools)) as scheduler:
            receipt = await gateway.conversation.connect("pc", "room").send("测试")
            job = await asyncio.wait_for(scheduler.wait(receipt.job_id), timeout=4)
            assert job.status == "completed"
            for i, creator in enumerate(["main", "support", "support"]):
                db.schedules.create_schedule(
                    user_id="u",
                    conversation_id="room",
                    title=f"跟进{i}",
                    trigger_at=now + timedelta(seconds=1),
                    created_by=creator,
                )
                now += timedelta(seconds=1)
                scheduler.wakeup()
                await asyncio.wait_for(scheduler.wait_until_idle(), timeout=4)
            assert len(captured) == 4
            assert {"device_notify", "user_message"} <= {t.name for t in captured[0].tools}
            assert all(c.tools == captured[0].tools for c in captured)
            replies = db.outputs.list_outputs(user_id="u")
            assert [out.text for out in replies if out.text] == ["直接回复"] * 3 + ["工具回复"]
            assert db.notifications.send_user_notification(
                user_id="u",
                conversation_id="room",
                targets=("pc",),
                title="设备提醒",
                body="测试",
                files=[],
                expires_at=None,
                request_key="sample",
                fingerprint="one",
                tool_run_id=replies[-1].job_id,
            )

    with SQLiteStore(clock=lambda: now, records_storage_path=tmp_path / "records") as store:
        asyncio.run(run(store))


def test_memory_uses_one_prompt_and_tool_set_for_every_batch(tmp_path):
    captured = []
    vault = MemoryVault(tmp_path / "user")
    vault.initialize()
    path = "agent-character/character.md"

    class Model:
        async def stream(self, context):
            if isinstance(context.messages[-1], ToolResultMessage):
                assert not context.messages[-1].is_error
                yield AssistantMessage("OK")
                return
            captured.append(context)
            yield AssistantMessage(
                tool_calls=(
                    ToolCall(
                        "write",
                        "memory_write",
                        {
                            "path": path,
                            "content": f"version {len(captured)}",
                        },
                    ),
                ),
                finish_reason="tool_calls",
            )

    async def run(db):
        for room in ("one", "two"):
            db.register_conversation(room, "u")
        db.register_conversation("private", "another")
        factory = partial(
            create_background_tools,
            db,
            timezone=db.timezone,
            workspace=tmp_path,
            devices=None,
            connectors=ConnectorManager(),
        )
        worker = MemoryWorker(
            db,
            {"u": vault},
            Model(),
            MemorySettings(),
            timezone=db.timezone,
            tool_factory=factory,
        )
        for i, channel in enumerate(("conversation", "record:document", "maintenance"), 1):
            await worker._run(
                "u",
                channel,
                "资料",
                db.now_utc(),
                batch_key=str(i),
                room="one" if i == 1 else None,
                owner_id=None,
            )
            assert vault.read_text(path) == f"version {i}"
        assert all(c.system_prompt == MEMORY_SYSTEM_PROMPT for c in captured)
        assert len(captured) == 3 and all(c.tools == captured[0].tools for c in captured)
        for role in ("memory", "perception"):
            tools = factory("u", role=role)
            read = next(t for t in tools if t.name == "schedule_read")
            assert read.definition.parameters["properties"]["conversation_id"]["enum"] == [
                "one",
                "two",
            ]
            denied = await read.execute(
                read.parameters(conversation_id="private"), ToolContext("scope", 1)
            )
            assert denied.is_error

    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        asyncio.run(run(store))


def test_support_discovery_schedule_and_receipts_use_same_tools(tmp_path):
    now = datetime(2026, 12, 21, 4, tzinfo=UTC)
    vault = MemoryVault(tmp_path / "user")
    vault.initialize()
    captured = []

    class Model:
        async def stream(self, context):
            captured.append(context)
            yield AssistantMessage("OK")

    async def run(db):
        nonlocal now
        db.register_conversation("room", "u")
        db.support.configure(SupportAgentSettings(), {"u"})
        db.sessions.acquire_scheduler("owner")
        worker = SupportWorker(db, {"u": vault}, Model())
        moment = db.support.now()
        db.support.enqueue("u", "room", "discovery", "查看近期活动", moment, moment + 60)
        await worker.work("u", owner_id="owner")
        db.schedules.create_schedule(
            user_id="u",
            conversation_id="room",
            title="跟进项目",
            trigger_at=now + timedelta(seconds=1),
            recipient="support",
        )
        now += timedelta(seconds=1)
        assert db.schedules.dispatch_due_schedules(owner_id="owner") == 1
        await worker.work("u", owner_id="owner")
        with db.agent_runs.track("u", "support", "schedule", owner_id="owner") as origin:
            run_id = origin.tool_run_id
        db.agent_runs.deliver_tool_receipt(
            "u",
            run_id,
            "call-1",
            EventInput(
                device_id="pc",
                producer_event_id="result-1",
                layer="notification",
                type="tool.result",
                conversation_id="room",
                payload={"text": "结果已收到"},
            ),
        )
        await worker.scan("u", owner_id="owner")
        await worker.work("u", owner_id="owner")
        await worker.scan("u", owner_id="owner")
        assert worker.health()["pending_candidates"] == 0
        discovery, scheduled, receipt = captured
        assert discovery.tools == scheduled.tools == receipt.tools
        assert discovery.system_prompt == scheduled.system_prompt == receipt.system_prompt
        assert "自主发现" in discovery.messages[0].text
        assert "日程到点" in scheduled.messages[0].text
        assert "结果已收到" in receipt.messages[0].text

    with SQLiteStore(clock=lambda: now, records_storage_path=tmp_path / "records") as store:
        asyncio.run(run(store))


def test_perception_single_and_mixed_conversations_use_same_tools(tmp_path):
    now = datetime(2026, 12, 21, 4, tzinfo=UTC)
    vault = MemoryVault(tmp_path / "user")
    vault.initialize()
    captured = []

    class Model:
        async def stream(self, context):
            captured.append(context)
            yield AssistantMessage("OK")

    async def run(db):
        gateway = EventGateway(db)
        gateway.register_device(Device(device_id="pc", user_id="u"))
        for room in ("one", "two"):
            gateway.register_conversation(room, "u")
        worker = PerceptionWorker(
            db,
            {"u": vault},
            Model(),
            PerceptionAgentSettings(bucket_threshold=1, debounce_seconds=0, cooldown_seconds=0),
            timezone=db.timezone,
            tool_factory=partial(
                create_background_tools,
                db,
                timezone=db.timezone,
                workspace=tmp_path,
                devices=None,
                connectors=ConnectorManager(),
                role="perception",
            ),
        )
        for idx, room in enumerate(("one", "one", "two")):
            db.append(
                EventInput(
                    device_id="pc",
                    producer_event_id=str(idx),
                    layer="perception",
                    conversation_id=room,
                    type="state.observed",
                    occurred_at=now,
                    payload={
                        "subject": "device:pc",
                        "state_key": "desktop.window_span",
                        "value": {
                            "foreground_app": "editor",
                            "window_title": f"项目{idx}",
                            "started_at": (now - timedelta(seconds=60)).isoformat(),
                            "ended_at": now.isoformat(),
                            "duration_seconds": 60,
                        },
                    },
                )
            )
            if idx != 1:
                worked, _ = await worker.process_user("u", force=idx == 2)
                assert worked
        single, mixed = captured
        assert single.tools == mixed.tools
        names = {tool.name for tool in single.tools}
        assert "schedule_read" in names and "schedule_write" not in names

    with SQLiteStore(clock=lambda: now, records_storage_path=tmp_path / "records") as store:
        asyncio.run(run(store))
