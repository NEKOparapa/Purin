import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from purin.agent import (
    AgentContext,
    AgentRunner,
    AssistantMessage,
    Tool,
    ToolCall,
    ToolResultMessage,
)
from purin.agent.tools.builtin import ReadInput, create_read_tool
from purin.agent.tools.registry import create_conversation_tools
from purin.config.models import MemorySettings, PerceptionAgentSettings
from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.integrations.connectors import ConnectorManager
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.runtime.scheduler import RunScheduler
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


def test_perception_read_is_scoped_to_memory_account_and_absent_from_chat(tmp_path: Path) -> None:
    class Model:
        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            assert "perception_read" in {tool.name for tool in context.tools}
            last = context.messages[-1]
            if isinstance(last, ToolResultMessage):
                result = json.loads(last.content)
                assert not last.is_error and result["count"] == 1
                assert "匹配-甲" in result["items"][0]
                yield AssistantMessage("已核实")
                return
            assert all("匹配-" not in message.text for message in context.reference_messages)
            yield AssistantMessage(tool_calls=(
                ToolCall("lookup", "perception_read", {"query": "匹配-"}),
            ))

    async def exercise() -> None:
        now = datetime(2026, 2, 1, 3, tzinfo=UTC)
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        with SQLiteStore(clock=lambda: now) as store:
            gateway = EventGateway(store)
            for user in ("甲", "乙"):
                gateway.register_device(Device(device_id=user, user_id=user))
                gateway.register_conversation(user, user)
                await gateway.perception.connect(user).observe(
                    "activity", f"匹配-{user}", occurred_at=now
                )
            chat_tools = create_conversation_tools(
                store, "甲", timezone="UTC", workspace=tmp_path, vault=vault,
                allow_character_write=lambda: False, reply_device_id=lambda: None,
                devices=None, connectors=ConnectorManager(),
            )
            assert "perception_read" not in {tool.name for tool in chat_tools}

            store.memory.set_schedule("甲", local_time="03:00", timezone="UTC")
            worker = MemoryWorker(store, {"甲": vault}, Model(), MemorySettings(), timezone="UTC")
            assert await worker.process_user("甲")
            rows, _ = store.history.browse_history(
                user_id="甲", conversation_id="甲", view="memoryagent"
            )
            assert any(row.role == "tool" and "匹配-甲" in row.text for row in rows)

    asyncio.run(exercise())


def test_scheduled_memory_run_keeps_tool_history_across_retry(tmp_path: Path) -> None:
    class Model:
        fail = True

        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            if isinstance(context.messages[-1], ToolResultMessage):
                if self.fail:
                    raise RuntimeError("model unavailable")
                yield AssistantMessage("维护完成")
            else:
                yield AssistantMessage(tool_calls=(
                    ToolCall("read", "memory_read", {"action": "list", "path": "note"}),
                ))

    async def exercise() -> None:
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        (vault.root / "note" / "example.md").write_text("一条笔记", encoding="utf-8")
        now = datetime(2026, 2, 1, 3, tzinfo=UTC)
        with SQLiteStore(clock=lambda: now) as store:
            store.register_conversation("room", "owner")
            store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
            model = Model()
            worker = MemoryWorker(store, {"owner": vault}, model, MemorySettings(), timezone="UTC")
            with pytest.raises(RuntimeError, match="model unavailable"):
                await worker.process_user("owner")
            model.fail = False
            assert await worker.process_user("owner")
            assert not await worker.process_user("owner")

            rows, cursor = store.history.browse_history(
                user_id="owner", conversation_id="room", view="memoryagent"
            )
            assert cursor is None
            for status in ("failed", "completed"):
                attempt = [row for row in reversed(rows) if row.run and row.run["status"] == status]
                assert len({row.run["id"] for row in attempt}) == 1
                assert all(row.run["channel"] == "maintenance" for row in attempt)
                assert sum(row.text == "执行计划中的记忆整理。" for row in attempt) == 1
                call = next(row for row in attempt if row.role == "assistant")
                receipt = next(row for row in attempt if row.role == "tool")
                assert "memory_read(" in call.text and "example.md" in receipt.text
                assert attempt.index(call) < attempt.index(receipt)
                if status == "completed":
                    assert attempt[-1].text == "维护完成"
                else:
                    assert "model unavailable" in attempt[-1].run["error"]

    asyncio.run(exercise())


def test_memory_batches_bind_tools_to_their_source_and_recover_optional_errors(
    tmp_path: Path,
) -> None:
    class Model:
        tool = "read"

        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            last = context.messages[-1]
            if isinstance(last, ToolResultMessage):
                assert last.name == self.tool and last.is_error
                yield AssistantMessage("已根据现有资料完成整理")
            else:
                arguments = {"path": "note/missing.md"}
                if self.tool == "memory_read":
                    arguments["action"] = "read"
                yield AssistantMessage(tool_calls=(ToolCall("lookup", self.tool, arguments),))

    async def exercise() -> None:
        rooms: list[str | None] = []

        def factory(user: str, room: str | None) -> tuple[Tool[ReadInput], ...]:
            assert user == "owner"
            rooms.append(room)
            return (create_read_tool(tmp_path),)

        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        now = datetime(2026, 2, 1, 3, tzinfo=UTC)
        with SQLiteStore(clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="desktop", user_id="owner"))
            for room in ("first", "second"):
                gateway.register_conversation(room, "owner")
                await gateway.conversation.connect("desktop", room).send("短消息")
            await gateway.conversation.connect("desktop", "first").send("长" * 2200)
            store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
            model = Model()
            worker = MemoryWorker(
                store, {"owner": vault}, model, MemorySettings(max_batch_chars=1024),
                timezone="UTC", tool_factory=factory,
            )
            assert await worker.process_user("owner")  # Two rooms in one batch.
            assert rooms == [None]
            assert await worker.process_user("owner")  # Long single-room input spans batches.
            assert rooms[1:] == ["first"] * 3
            model.tool = "memory_read"
            with pytest.raises(RuntimeError, match="failed tool calls"):
                await worker.process_user("owner")  # Scheduled maintenance stays pending.
            model.tool = "read"
            assert await worker.process_user("owner")
            assert not await worker.process_user("owner")
            assert rooms[-2:] == [None, None]
            attempts = store._connection.execute("SELECT id FROM agent_runs").fetchall()
            assert len(attempts) == len(rooms)

    asyncio.run(exercise())


def test_due_memory_plan_completes_during_an_active_conversation(tmp_path: Path) -> None:
    async def exercise() -> None:
        first_request = asyncio.Event()
        followup_request = asyncio.Event()
        finish_main = asyncio.Event()
        memory_started = asyncio.Event()
        finish_memory = asyncio.Event()
        maintenance_started = asyncio.Event()
        perception_started = asyncio.Event()

        class ChatModel:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                if first_request.is_set():
                    followup_request.set()
                first_request.set()
                await finish_main.wait()
                yield AssistantMessage("收到")

        class MemoryModel:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                last = context.messages[-1]
                if isinstance(last, ToolResultMessage):
                    assert not last.is_error
                    yield AssistantMessage("整理完成")
                else:
                    if "来源：maintenance" in context.system_prompt:
                        maintenance_started.set()
                    memory_started.set()
                    await finish_memory.wait()
                    yield AssistantMessage(tool_calls=(
                        ToolCall("read", "memory_read", {"action": "list", "path": "note"}),
                    ))

        class PerceptionModel:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                await memory_started.wait()
                perception_started.set()
                yield AssistantMessage("正在读书")

        now = datetime(2026, 2, 1, 2, 59, 59, tzinfo=UTC)
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        vaults = {"owner": vault}
        with SQLiteStore(clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="desktop", user_id="owner"))
            gateway.register_conversation("room", "owner")
            chat = gateway.conversation.connect("desktop", "room")
            plan = store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
            memory = MemoryWorker(store, vaults, MemoryModel(), MemorySettings(), timezone="UTC")
            perception = PerceptionWorker(
                store, vaults, PerceptionModel(),
                PerceptionAgentSettings(bucket_threshold=2, debounce_seconds=0), timezone="UTC",
            )
            async with asyncio.timeout(5), RunScheduler(
                gateway, lambda _: AgentRunner(ChatModel()), memory_vaults=vaults,
                memory_worker=memory, perception_worker=perception, max_concurrency=1,
            ) as scheduler:
                initial = await chat.send("我喜欢红茶")
                await first_request.wait()
                now = plan.next_run_at
                await gateway.perception.connect("desktop").observe("activity", "reading")
                await perception_started.wait()  # All three models have entered concurrently.

                followup = await chat.send("请记住我周三有课")
                await followup_request.wait()
                finish_memory.set()
                await maintenance_started.wait()
                # Rechecking each worker waits for its active batch to commit.
                assert not await memory.process_user("owner")
                assert not (await perception.process_user("owner"))[0]
                assert "正在读书" in vault.read_blackboard()[0]

                progress = store.memory.profile_status("owner")
                assert progress.cursor == progress.latest_seq > 0
                assert store.memory.schedule("owner").next_run_at == now + timedelta(days=1)
                assert initial.job_id and store.sessions.get_job(initial.job_id).status == "running"
                rows, _ = store.history.browse_history(
                    user_id="owner", conversation_id="room", view="memoryagent"
                )
                inputs = [row.text for row in reversed(rows) if "用户原话：" in row.text]
                assert len(inputs) == 2
                assert "我喜欢红茶" in inputs[0] and "请记住我周三有课" in inputs[1]
                assert all(row.run and row.run["status"] == "completed" for row in rows)

                finish_main.set()
                assert followup.job_id
                assert (await scheduler.wait(followup.job_id)).status == "completed"

    asyncio.run(exercise())
