import asyncio
from collections.abc import AsyncIterator

import pytest
from pydantic import BaseModel

from purin.agent import (
    AgentContext,
    AgentRunner,
    AssistantMessage,
    ModelEvent,
    ModelProtocolError,
    Tool,
    ToolCall,
    ToolContext,
    ToolResult,
)
from purin.agent.core.activity import AgentActivity


def test_overlapping_runs_expose_requests_and_release_activity_on_cancel_or_failure() -> None:
    async def scenario() -> None:
        monitor = AgentActivity()
        activity = monitor.observe("main")
        in_tool = asyncio.Event()
        in_model = asyncio.Event()
        fail_model = asyncio.Event()

        class Arguments(BaseModel):
            value: str

        async def execute(arguments: Arguments, context: ToolContext) -> ToolResult:
            in_tool.set()
            await asyncio.Event().wait()
            return ToolResult("never reached")

        class ToolModel:
            async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
                yield AssistantMessage(
                    tool_calls=(ToolCall("a", "lookup", {"value": "private argument"}),),
                    finish_reason="tool_calls",
                )

        class FailingModel:
            async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
                in_model.set()
                await fail_model.wait()
                if fail_model.is_set():
                    raise ValueError("private provider error")
                yield AssistantMessage()

        tool_runner = AgentRunner(
            ToolModel(), system_prompt="first role prompt",
            tools=(Tool("lookup", "Find a record", Arguments, execute),), activity=activity,
        )
        model_runner = AgentRunner(FailingModel(), system_prompt="", activity=activity)
        assert monitor.last_input("main") is None
        tool_run = asyncio.create_task(tool_runner.run("private user message"))
        async with asyncio.timeout(2):
            await in_tool.wait()
            captured = monitor.last_input("main")
            assert captured is not None
            prompt, tools = captured
            assert prompt == "first role prompt"
            assert tools[0]["parameters"]["properties"]["value"]["type"] == "string"
            assert monitor.input_revision("main") == 1
            failing_run = asyncio.create_task(model_runner.run("a different conversation"))
            await in_model.wait()
            snapshot = monitor.snapshot("main")
            assert snapshot["active_count"] == 2
            assert snapshot["model_count"] == 1
            assert snapshot["phase"] == "tool"
            assert snapshot["active_tools"] == ["lookup"]
            assert monitor.last_input("main") == ("", [])
            assert monitor.input_revision("main") == 2
            starts = [e for e in snapshot["events"] if e["type"] == "model_start"]
            assert [e["prompt_chars"] for e in starts] == [0, len("first role prompt")]
            assert all(e["turn"] == 1 for e in starts)
            tool_runner.cancel()
            with pytest.raises(asyncio.CancelledError):
                await tool_run
            snapshot = monitor.snapshot("main")
            assert snapshot["phase"] == "model" and snapshot["active_count"] == 1
            assert snapshot["events"][0]["status"] == "cancelled"
            fail_model.set()
            with pytest.raises(ValueError):
                await failing_run
        snapshot = monitor.snapshot("main")
        assert snapshot["phase"] == "idle" and snapshot["active_count"] == 0
        assert snapshot["model_count"] == 0
        assert snapshot["events"][0]["status"] == "error"
        ends = [e for e in snapshot["events"] if e["type"] == "model_end"]
        assert [(e["turn"], e["status"]) for e in ends] == [(1, "error"), (1, "completed")]
        assert "private" not in str(snapshot)
        assert "first role prompt" not in str(snapshot)
        assert monitor.snapshot("perception")["events"] == []

    asyncio.run(scenario())


def test_repeated_inputs_keep_revision_and_bounded_event_history() -> None:
    class Done:
        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            yield AssistantMessage(text="done")

    async def scenario() -> None:
        monitor = AgentActivity()
        runner = AgentRunner(Done(), activity=monitor.observe("memory"))
        for _ in range(35):
            await runner.run("one batch", record_history=False)
        assert monitor.input_revision("memory") == 1
        assert monitor.last_input("memory") == ("", [])
        requests = monitor.requests("memory")
        assert len(requests) == len({r.id for r in requests}) == 8
        assert "one batch" not in str(requests)
        events = monitor.snapshot("memory")["events"]
        assert len(events) == 32
        assert events[0]["status"] == "completed"
        assert [event["id"] for event in events] == list(range(140, 108, -1))
        assert [event["type"] for event in events[:4]] == [
            "agent_end", "model_end", "model_start", "agent_start",
        ]
        disabled = AgentActivity(enabled=False)
        await AgentRunner(Done(), activity=disabled.observe("memory")).run("another batch")
        assert disabled.last_input("memory") is None and not disabled.snapshot("memory")["events"]

    asyncio.run(scenario())


def test_model_end_on_cancel_and_invalid_final_response() -> None:
    async def scenario() -> None:
        monitor = AgentActivity()
        started = asyncio.Event()

        class Slow:
            async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
                started.set()
                await asyncio.Event().wait()
                yield AssistantMessage()

        runner = AgentRunner(Slow(), system_prompt="系统🪴", activity=monitor.observe("main"))
        task = asyncio.create_task(runner.run("input"))
        async with asyncio.timeout(2):
            await started.wait()
            assert monitor.snapshot("main")["model_count"] == 1
            runner.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        snapshot = monitor.snapshot("main")
        assert snapshot["model_count"] == 0
        assert [(e["type"], e["status"]) for e in snapshot["events"][:2]] == [
            ("agent_end", "cancelled"), ("model_end", "cancelled"),
        ]
        assert snapshot["events"][2]["prompt_chars"] == 3

        class Truncated:
            async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
                yield AssistantMessage(text="unpublished text", finish_reason="length")

        invalid = AgentRunner(Truncated(), activity=monitor.observe("memory"))
        with pytest.raises(ModelProtocolError):
            await invalid.run("input")
        snapshot = monitor.snapshot("memory")
        end = snapshot["events"][1]
        assert (end["type"], end["status"], end["turn"]) == ("model_end", "error", 1)
        assert snapshot["phase"] == "idle"
        assert "unpublished text" not in str(snapshot)

    asyncio.run(scenario())
