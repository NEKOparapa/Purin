import asyncio
import sqlite3
from collections.abc import AsyncIterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest

from purin.agent import AgentContext, AgentRunner, AssistantMessage, ToolCall
from purin.agent.tools.conversation.replies import conversation_reply_tools
from purin.events.core.types import Device, SchedulerBusyError
from purin.events.ingress import EventGateway
from purin.events.runtime.scheduler import RunScheduler
from purin.events.storage.sqlite import SQLiteStore


class _Model:
    def __init__(self, *, fail_after_tool: bool = False) -> None:
        self.fail_after_tool = fail_after_tool
        self.calls = 0

    async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
        self.calls += 1
        if self.fail_after_tool and self.calls == 1:
            yield AssistantMessage(tool_calls=(
                ToolCall("progress", "quick_reply", {"messages": ["working"]}),
            ))
        elif self.fail_after_tool and self.calls == 2:
            raise RuntimeError("model unavailable")
        else:
            yield AssistantMessage("done")


def _block_terminal_writes(
    store: SQLiteStore, monkeypatch: pytest.MonkeyPatch,
) -> tuple[asyncio.Event, Mock]:
    first_write = asyncio.Event()

    def unavailable(*args, **kwargs) -> None:
        first_write.set()
        raise sqlite3.OperationalError("temporarily unavailable")

    writer = Mock(wraps=store.sessions.fail_job, side_effect=unavailable)
    monkeypatch.setattr(store.sessions, "fail_job", writer)
    return first_write, writer


def test_failed_run_retries_terminal_write_while_other_conversations_progress(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def exercise() -> None:
        with SQLiteStore() as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(user_id="owner", device_id="phone"))
            models = {"first": _Model(fail_after_tool=True), "second": _Model()}
            for room in models:
                gateway.register_conversation(room, "owner")
            first_write, writer = _block_terminal_writes(store, monkeypatch)
            async with asyncio.timeout(5), RunScheduler(
                gateway, lambda room: AgentRunner(models[room], tools=conversation_reply_tools()),
                max_concurrency=1, poll_interval=0.01,
            ) as scheduler:
                chat = gateway.conversation.connect("phone", "first")
                original = await chat.send("first request")
                assert original.job_id
                await first_write.wait()
                idle = asyncio.create_task(scheduler.wait_until_idle())
                done, _ = await asyncio.wait({idle}, timeout=0.03)
                assert not done
                next_message = await chat.send("next request")
                independent = await gateway.conversation.connect("phone", "second").send("hello")
                assert independent.job_id and next_message.job_id
                assert (await scheduler.wait(independent.job_id)).status == "completed"
                assert store.sessions.get_job(original.job_id).status == "running"
                assert store.sessions.get_job(next_message.job_id).status == "queued"
                writer.side_effect = None
                await idle
                failed = await scheduler.wait(original.job_id)
                assert failed.status == "failed" and "model unavailable" in (failed.error or "")
                assert (await scheduler.wait(next_message.job_id)).status == "completed"
                assert writer.call_count >= 2
                assert all(call == writer.call_args for call in writer.call_args_list)
                assert models["first"].calls == 3
                assert [o.text for o in store.outputs.list_outputs(job_id=original.job_id)] == [
                    "working"
                ]

    asyncio.run(exercise())


@pytest.mark.parametrize("writable_at_close", [True, False])
def test_close_preserves_pending_failure_or_recovers_it_on_takeover(
    writable_at_close: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def exercise() -> None:
        with SQLiteStore() as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(user_id="owner", device_id="phone"))
            gateway.register_conversation("room", "owner")
            model = _Model(fail_after_tool=True)
            first_write, writer = _block_terminal_writes(store, monkeypatch)
            async with asyncio.timeout(5):
                async with RunScheduler(
                    gateway, lambda _: AgentRunner(model, tools=conversation_reply_tools())
                ):
                    chat = gateway.conversation.connect("phone", "room")
                    original = await chat.send("first request")
                    await first_write.wait()
                    next_message = await chat.send("next request")
                    if writable_at_close:
                        writer.side_effect = None
                assert original.job_id and next_message.job_id
                assert store.sessions.get_job(original.job_id).status == (
                    "failed" if writable_at_close else "running"
                )
                writer.side_effect = None
                async with RunScheduler(gateway, lambda _: AgentRunner(model)) as recovered:
                    assert (await recovered.wait(next_message.job_id)).status == "completed"
                    assert (await recovered.wait(original.job_id)).status == (
                        "failed" if writable_at_close else "interrupted"
                    )
                assert model.calls == 3

    asyncio.run(exercise())


@pytest.mark.parametrize("takeover", [False, True])
def test_contended_terminal_write_respects_scheduler_lease(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, takeover: bool,
) -> None:
    async def exercise() -> None:
        database = tmp_path / "events.db"
        now = datetime(2026, 1, 1, tzinfo=UTC)
        with (
            SQLiteStore(database, clock=lambda: now) as store,
            closing(sqlite3.connect(database)) as blocker,
        ):
            gateway = EventGateway(store)
            gateway.register_device(Device(user_id="owner", device_id="phone"))
            gateway.register_conversation("room", "owner")
            model = _Model(fail_after_tool=True)
            store._connection.execute("PRAGMA busy_timeout=0")
            blocked = asyncio.Event()
            commit = store.sessions.fail_job

            def with_write_lock(*args, **kwargs) -> None:
                if not blocked.is_set():
                    blocker.execute("BEGIN IMMEDIATE")
                    blocked.set()
                commit(*args, **kwargs)

            monkeypatch.setattr(store.sessions, "fail_job", with_write_lock)
            async with asyncio.timeout(5), RunScheduler(
                gateway, lambda _: AgentRunner(model, tools=conversation_reply_tools()),
                poll_interval=0.01,
            ) as scheduler:
                chat = gateway.conversation.connect("phone", "room")
                original = await chat.send("first request")
                await blocked.wait()
                await asyncio.sleep(0.05)
                blocker.rollback()
                assert original.job_id
                if takeover:
                    now += timedelta(minutes=1)
                    with SQLiteStore(database, clock=lambda: now) as successor:
                        successor.sessions.acquire_scheduler("next")
                        with pytest.raises(RuntimeError) as stopped:
                            await scheduler.wait_until_stopped()
                        assert isinstance(stopped.value.__cause__, SchedulerBusyError)
                        assert successor.sessions.get_job(original.job_id).status == "interrupted"
                        successor.sessions.heartbeat_scheduler("next")
                    assert model.calls == 2
                    return
                assert (await scheduler.wait(original.job_id)).status == "failed"
                followup = await chat.send("next request")
                assert followup.job_id
                assert (await scheduler.wait(followup.job_id)).status == "completed"
                assert model.calls == 3

    asyncio.run(exercise())
