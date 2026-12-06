import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from purin.agent import (
    AgentContext,
    AssistantMessage,
    ModelProtocolError,
    Tool,
    ToolCall,
    ToolResultMessage,
    UserMessage,
)
from purin.agent.tools.builtin import ReadInput, create_read_tool
from purin.config.models import PerceptionAgentSettings
from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.storage.history import HistoryItem
from purin.events.storage.sqlite import SQLiteStore
from purin.memory.vault import MemoryVault


class RetryModel:
    def __init__(self) -> None:
        self.prompts: list[str] = []
        self.lookup_results: list[str] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
        assert [tool.name for tool in context.tools] == ["perception_read"]
        last = context.messages[-1]
        if isinstance(last, ToolResultMessage):
            assert last.tool_call_id == "lookup" and not last.is_error
            result = json.loads(last.content)
            assert result["count"] == 1
            assert "reading" in result["items"][0] and "other-private" not in last.content
            self.lookup_results.append(result["items"][0])
            if len(self.prompts) == 1:
                raise RuntimeError("model unavailable")
            yield AssistantMessage("Observed reading and drafting.")
            return
        message = context.messages[0]
        assert isinstance(message, UserMessage)
        self.prompts.append(message.text)
        yield AssistantMessage(tool_calls=(
            ToolCall("lookup", "perception_read", {"query": "reading"}),
        ))


def test_perception_worker_history(tmp_path: Path) -> None:
    asyncio.run(check_worker_history(tmp_path))


def test_perception_receives_a_delayed_answer_from_another_conversation(tmp_path: Path) -> None:
    prompts: list[str] = []
    rooms: list[str | None] = []

    class Model:
        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            last = context.messages[-1]
            assert isinstance(last, UserMessage)
            prompts.append(last.text)
            if len(prompts) == 1:
                raise RuntimeError("temporary failure")
            yield AssistantMessage("已归纳活动")

    def factory(user: str, room: str | None) -> tuple[Tool[ReadInput], ...]:
        rooms.append(room)
        return (create_read_tool(tmp_path),)

    async def exercise() -> None:
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        with SQLiteStore() as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="desktop", user_id="owner"))
            for room in ("a", "b"):
                gateway.register_conversation(room, "owner")
            with store.agent_runs.track("owner", "perception", "activity") as origin:
                question = store.questions.create(
                    user_id="owner", conversation_id="b", run_id=origin.tool_run_id,
                    call_id="question", title="行程", question="几点开始？",
                )
            store.questions.answer(
                user_id="owner", conversation_id="b", device_id="desktop",
                id=question.id, answer_text="周一上午九点",
            )
            worker = PerceptionWorker(
                store, {"owner": vault}, Model(), PerceptionAgentSettings(), timezone="UTC",
                tool_factory=factory,
            )
            source = gateway.perception.connect("desktop", conversation_id="a")
            await source.observe("activity", "reading")
            with pytest.raises(RuntimeError, match="temporary failure"):
                await worker.process_user("owner", force=True)
            assert (await worker.process_user("owner", force=True))[0]
            await source.observe("activity", "writing")
            assert (await worker.process_user("owner", force=True))[0]
            assert rooms == [None, None, "a"]
            for prompt in prompts[:2]:
                assert "[来源会话 a]" in prompt and "周一上午九点" in prompt
            assert "周一上午九点" not in prompts[2]

    asyncio.run(exercise())


async def check_worker_history(tmp_path: Path) -> None:
    vault = MemoryVault(tmp_path / "vault")
    vault.initialize()
    model = RetryModel()
    now = datetime(2026, 1, 14, 12, tzinfo=UTC)
    with SQLiteStore(tmp_path / "events.sqlite", clock=lambda: now) as store:
        store.register_device(Device(device_id="desktop", user_id="owner"))
        store.register_conversation("main", "owner")
        store.register_device(Device(device_id="phone", user_id="other"))
        store.register_conversation("other-room", "other")
        gateway = EventGateway(store)
        endpoint = gateway.perception.connect("desktop")
        await gateway.perception.connect("phone").observe(
            "activity", "reading other-private", occurred_at=now
        )
        worker = PerceptionWorker(
            store, {"owner": vault}, model,
            PerceptionAgentSettings(bucket_threshold=4, debounce_seconds=0), timezone="UTC",
        )

        def history() -> list[HistoryItem]:
            return store.history.browse_history(
                user_id="owner", conversation_id="main", view="perceptionagent"
            )[0]

        await endpoint.observe("activity", "reading", occurred_at=now)
        assert not (await worker.process_user("owner"))[0]
        assert not history()

        await endpoint.observe("activity", "drafting", occurred_at=now)
        with pytest.raises(RuntimeError, match="model unavailable"):
            await worker.process_user("owner")
        assert (await worker.process_user("owner"))[0]
        assert not (await worker.process_user("owner"))[0]

        records = history()
        inputs = [record for record in records if record.role == "user"]
        assert [record.text for record in inputs] == list(reversed(model.prompts))
        assert all("reading" in record.text and "drafting" in record.text for record in inputs)
        assert [record.run["status"] for record in inputs] == ["completed", "failed"]
        assert inputs[0].run["id"] != inputs[1].run["id"]
        assert "model unavailable" in inputs[1].run["error"]
        failed = [record.role for record in reversed(records) if record.run == inputs[1].run]
        assert failed == ["user", "assistant", "tool"]
        complete = [record for record in reversed(records) if record.run == inputs[0].run]
        assert [record.role for record in complete] == ["user", "assistant", "tool", "assistant"]
        assert "perception_read" in complete[1].text
        assert "reading" in complete[2].text and "other-private" not in complete[2].text
        assert complete[-1].text == "Observed reading and drafting."
        assert complete[-1].text in vault.read_blackboard()[0]

        merged, _ = store.history.browse_history(
            user_id="owner", conversation_id="main", view="merged"
        )
        # The clock is frozen: both attempts and both source events share a timestamp.
        cursor = None
        for expected in merged:
            page, cursor = store.history.browse_history(
                user_id="owner", conversation_id="main", view="merged", cursor=cursor, limit=1
            )
            assert page == [expected]
        assert cursor is None
        attempts = [event for event in merged if event.run]
        assert [attempt.run for attempt in attempts] == [entry.run for entry in inputs]
        assert merged[:2] == attempts
        sources = {event.id: event.text for event in merged if event.layer}
        assert len(sources) == 2
        for attempt, returned in zip(reversed(attempts), model.lookup_results, strict=True):
            batch = [source for source in attempt.members if source["via"] == "batch"]
            assert {source["id"]: source["text"] for source in batch} == sources
            lookup, = [source for source in attempt.members if source["via"] == "tool"]
            assert lookup["id"] in sources and "reading" in sources[lookup["id"]]
            assert lookup["text"] == returned


def test_new_perception_runs_inherit_only_the_board_and_local_daily_record(tmp_path: Path) -> None:
    class Model:
        def __init__(self) -> None:
            self.first_inputs: list[str] = []

        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            messages = context.for_model().messages
            last = messages[-1]
            if isinstance(last, ToolResultMessage):
                assert last.tool_call_id == "previous-lookup" and not last.is_error
                assert "sensor-payload-1" in json.loads(last.content)["items"][0]
            else:
                assert isinstance(last, UserMessage)
                assert all(isinstance(message, UserMessage) for message in messages)
                self.first_inputs.append("\n".join([
                    context.system_prompt,
                    *(message.text for message in messages if isinstance(message, UserMessage)),
                ]))
                if len(self.first_inputs) == 4:
                    call = ToolCall(
                        "previous-lookup", "perception_read", {"query": "sensor-payload-1"},
                    )
                    yield AssistantMessage("assistant-before-lookup", tool_calls=(call,))
                    return
            n = len(self.first_inputs)
            yield AssistantMessage(
                f"<shared_blackboard_md>board-{n}</shared_blackboard_md>\n"
                f"<daily_summary>summary-{n}</daily_summary>\n"
                f"<daily_overview>- overview-{n}</daily_overview>\n"
                f'<daily_entry mode="append">- diary-entry-{n}</daily_entry>\n'
                "assistant-outside-documents"
            )

    async def exercise() -> None:
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        model = Model()
        now = datetime(2026, 1, 14, 15, 55, tzinfo=UTC)
        with SQLiteStore(clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="desktop", user_id="owner"))
            gateway.register_conversation("main", "owner")
            capture = gateway.perception.connect("desktop")
            chat = gateway.conversation.connect("desktop", "main")
            worker = PerceptionWorker(
                store, {"owner": vault}, model,
                PerceptionAgentSettings(bucket_threshold=2, debounce_seconds=0, cooldown_seconds=0),
                timezone="Asia/Shanghai",
            )
            for n in range(1, 7):
                if n == 5:
                    await chat.send("private-main-dialogue", occurred_at=now)
                await capture.observe("activity", f"sensor-payload-{n}", occurred_at=now)
                assert (await worker.process_user("owner"))[0]
                now += timedelta(minutes=1)
            yesterday = vault.read_text("note/daily/2026-01-14.md")
            await capture.observe(
                "late-activity", "delayed-reading", occurred_at=now - timedelta(minutes=3),
            )
            assert (await worker.process_user("owner"))[0]

        assert len(model.first_inputs) == 7
        same_day, next_day, late = model.first_inputs[-3:]
        assert all(f"diary-entry-{n}" in same_day for n in range(1, 5))
        assert all(text in same_day for text in (
            "summary-4", "overview-4", "board-4", "sensor-payload-5",
        ))
        for text in (
            "sensor-payload-1", "sensor-payload-4", "previous-lookup",
            "assistant-before-lookup", "assistant-outside-documents", "private-main-dialogue",
        ):
            assert all(text not in prompt for prompt in (same_day, next_day, late))
        assert "board-5" in next_day and "sensor-payload-6" in next_day
        assert all(text not in next_day for text in ("diary-entry-", "overview-5", "summary-5"))
        assert all(text in late for text in (
            "board-6", "diary-entry-6", "2026-01-14", "2026-01-15", "delayed-reading",
        ))
        assert "diary-entry-5" not in late and "sensor-payload-6" not in late
        assert "diary-entry-5" in yesterday
        assert vault.read_text("note/daily/2026-01-14.md") == yesterday
        today = vault.read_text("note/daily/2026-01-15.md")
        assert "diary-entry-6" in today and "diary-entry-7" in today
        assert "活动日期 2026-01-14" in today

    asyncio.run(exercise())


def test_incomplete_perception_output_keeps_activity_pending(tmp_path: Path) -> None:
    class Model:
        output = "<shared_blackboard_md>unfinished</shared_blackboard_md>"

        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            yield AssistantMessage(self.output)

    async def exercise() -> None:
        model = Model()
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        now = datetime(2026, 1, 14, 12, tzinfo=UTC)
        with SQLiteStore(clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="desktop", user_id="owner"))
            worker = PerceptionWorker(
                store, {"owner": vault}, model, PerceptionAgentSettings(), timezone="UTC",
            )
            await gateway.perception.connect("desktop").observe("activity", "reading")
            with pytest.raises(ModelProtocolError, match="daily entry"):
                await worker.process_user("owner", force=True)
            assert store.perception_agent.get_state("owner").processed_seq == 0
            assert "unfinished" not in vault.read_blackboard()[0]
            with pytest.raises(FileNotFoundError):
                vault.read_text("note/daily/2026-01-14.md")

            model.output += '<daily_entry mode="append">- reading at noon</daily_entry>'
            assert (await worker.process_user("owner", force=True))[0]
            assert "reading at noon" in vault.read_text("note/daily/2026-01-14.md")
            assert "unfinished" in vault.read_blackboard()[0]

    asyncio.run(exercise())
