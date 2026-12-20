"""Exercise user_message with the real turn loop, delivery queue and SQLite history."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from pydantic import ValidationError

from purin.agent import (
    AgentContext,
    AgentRunner,
    AssistantMessage,
    ModelEvent,
    ToolCall,
    ToolResultMessage,
)
from purin.agent.tools.conversation.replies import (
    UserMessageRequest,
    conversation_reply_tools,
    user_message_tool,
)
from purin.events.core import Device
from purin.events.ingress import EventGateway
from purin.events.runtime import RunScheduler
from purin.events.storage.sqlite import SQLiteStore


def batch(*calls: ToolCall) -> AssistantMessage:
    return AssistantMessage(tool_calls=calls, finish_reason="tool_calls")


class Script:
    def __init__(self, *steps: AssistantMessage):
        self.steps = iter(steps)
        self.calls: list[AgentContext] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        self.calls.append(context)
        yield next(self.steps)


@asynccontextmanager
async def run_chat(db: Path, model: Script):
    with SQLiteStore(db) as store:
        store.register_conversation("room", "u")
        store.register_device(Device(device_id="phone", user_id="u"))
        gateway = EventGateway(store)
        tools = conversation_reply_tools(store, "room", lambda: "phone")
        runner = AgentRunner(model, tools=tools)
        async with RunScheduler(gateway, lambda _: runner, poll_interval=0.01) as scheduler:
            async with asyncio.timeout(5):
                sent = await gateway.conversation.connect("phone", "room").send(
                    "开始", occurred_at=store.now_utc()
                )
                assert sent.job_id
                job = await scheduler.wait(sent.job_id)
                assert job.status == "completed", job.error
                yield store, scheduler, job.job_id


def test_final_reply_commits_all_messages_and_skips_later_tools(tmp_path: Path) -> None:
    model = Script(
        batch(
            ToolCall(
                "reply",
                "user_message",
                dict(action="reply", messages=["第一条", "第二条"], end_turn=True),
            ),
            ToolCall("skip", "user_message", dict(action="ask", title="选择", question="哪天？")),
        )
    )

    async def run() -> None:
        async with run_chat(tmp_path / "db", model) as (store, _, job):
            assert len(model.calls) == 1
            outputs = store.outputs.list_outputs(job_id=job)
            assert [(o.device_id, o.text) for o in outputs] == [
                ("phone", "第一条"),
                ("phone", "第二条"),
            ]
            flags = store._connection.execute(
                "SELECT is_final FROM outputs WHERE job_id=? ORDER BY seq", (job,)
            )
            assert [row[0] for row in flags] == [0, 1]
            assert store.questions.list(user_id="u", conversation_id="room") == ([], None)
            receipts = [
                m for m in store.sessions.get_run_messages(job) if isinstance(m, ToolResultMessage)
            ]
            assert [(m.tool_call_id, m.is_error) for m in receipts] == [
                ("reply", False),
                ("skip", True),
            ]

    asyncio.run(run())


def test_question_can_end_turn_and_answer_starts_a_new_run(tmp_path: Path) -> None:
    model = Script(
        batch(
            ToolCall(
                "ask",
                "user_message",
                dict(
                    action="ask",
                    title="日期",
                    question="哪天？",
                    options=["周一", "周三"],
                    end_turn=True,
                ),
            )
        ),
        AssistantMessage("好的，周三见。"),
    )

    async def run() -> None:
        async with run_chat(tmp_path / "db", model) as (store, scheduler, job):
            assert len(model.calls) == 1
            assert not store.outputs.list_outputs()
            pending, _ = store.questions.list(user_id="u", conversation_id="room")
            (question,) = pending
            receipt = store.sessions.get_run_messages(job)[-1]
            assert isinstance(receipt, ToolResultMessage)
            assert json.loads(receipt.content)["id"] == question.id
            store.questions.answer(
                user_id="u",
                conversation_id="room",
                device_id="phone",
                id=question.id,
                selected_options=["周三"],
            )
            await scheduler.wait_until_idle()
            assert len(model.calls) == 2
            answer_text = model.calls[-1].messages[-1].text
            assert answer_text.splitlines()[0] == "周三" and question.id in answer_text
            assert "哪天？" not in answer_text
            (answer,) = store.outputs.list_outputs()
            assert answer.job_id != job and answer.device_id == "phone"
            assert answer.text == "好的，周三见。"

    asyncio.run(run())


def test_default_continues_and_silent_end_remains_independent(tmp_path: Path) -> None:
    model = Script(
        batch(ToolCall("reply", "user_message", dict(action="reply", messages=["请稍等"]))),
        batch(ToolCall("ask", "user_message", dict(action="ask", title="时间", question="几点？"))),
        batch(ToolCall("end", "end_session", {})),
    )

    async def run() -> None:
        async with run_chat(tmp_path / "db", model) as (store, _, job):
            assert len(model.calls) == 3
            assert [o.text for o in store.outputs.list_outputs()] == ["请稍等"]
            assert len(store.questions.list(user_id="u", conversation_id="room")[0]) == 1
            assert store.sessions.get_run_messages(job)[-1].name == "end_session"

    asyncio.run(run())


def test_failed_end_turn_call_leaves_the_model_in_control(tmp_path: Path) -> None:
    model = Script(
        batch(
            ToolCall("bad", "user_message", dict(action="ask", messages=["wrong"], end_turn=True))
        ),
        AssistantMessage("继续回答"),
    )

    async def run() -> None:
        async with run_chat(tmp_path / "db", model) as (store, _, _job):
            assert len(model.calls) == 2
            failure = model.calls[1].messages[-1]
            assert isinstance(failure, ToolResultMessage) and failure.is_error
            assert [o.text for o in store.outputs.list_outputs()] == ["继续回答"]
            assert not store.questions.list(user_id="u", conversation_id="room")[0]

    asyncio.run(run())


def test_role_and_action_boundaries(tmp_path: Path) -> None:
    reply = dict(action="reply", messages=["你好"])
    ask = dict(action="ask", title="日期", question="哪天？")
    with SQLiteStore(tmp_path / "db") as store:
        store.register_conversation("room", "u")
        support = user_message_tool(store, "room", lambda: None, ask_only=True)
        unbound = user_message_tool(store, None, lambda: None)
        assert support.parameters.model_validate(ask).action == "ask"
        assert not unbound.parameters.model_validate(reply).end_turn
        for schema, invalid in [
            (support.parameters, reply),
            (support.parameters, dict(ask, end_turn=True)),
            (unbound.parameters, ask),
            (UserMessageRequest, dict(reply, messages=[])),
            (UserMessageRequest, dict(reply, messages=[" "])),
            (UserMessageRequest, dict(reply, options=[])),
            (UserMessageRequest, dict(reply, title="Title")),
            (UserMessageRequest, dict(ask, messages=["Hello"])),
            (UserMessageRequest, dict(ask, end_turn="true")),
            (UserMessageRequest, dict(action="reply")),
        ]:
            with pytest.raises(ValidationError):
                schema.model_validate(invalid, strict=True)
