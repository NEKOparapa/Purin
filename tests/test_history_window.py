import asyncio
import hashlib
import json
import sqlite3
from collections.abc import AsyncIterator
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import pytest

from purin.agent import (
    AgentContext,
    AgentRunner,
    AssistantMessage,
    Message,
    ModelEvent,
    ToolCall,
    ToolResultMessage,
    UserMessage,
)
from purin.agent.context import (
    ContextBudget,
    ContextCheckpoint,
    ContextLimitError,
    EstimatedTokenCounter,
    MainContextManager,
    ModelSummarizer,
    SummaryError,
    SummaryRequest,
)
from purin.agent.context.types import HistoryPrefix, history_digest
from purin.events.core import Device, EventInput
from purin.events.ingress import EventGateway
from purin.events.runtime import ContextAssembler, RunScheduler
from purin.events.storage import model_history
from purin.events.storage.codec import decode_messages
from purin.events.storage.sqlite import SQLiteStore


class _Model:
    def __init__(self) -> None:
        self.requests: list[AgentContext] = []
        self.summaries: list[SummaryRequest] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        self.requests.append(context)
        yield AssistantMessage("answer" * 14)

    async def summarize(self, request: SummaryRequest) -> str:
        self.summaries.append(request)
        return f"summary {len(self.summaries)}"

    def runner(self, conversation: str) -> AgentRunner:
        budget = ContextBudget(1250, reserve_tokens=100, keep_recent_tokens=360,
                               max_summary_tokens=70)
        return AgentRunner(self, context_manager=MainContextManager(budget, self))


def test_oversized_summary_retries_only_compression_with_original_history() -> None:
    class VerboseModel(_Model):
        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            self.requests.append(context)
            yield AssistantMessage("太长" * 200 if len(self.requests) == 1 else "用户想设提醒")

    model = VerboseModel()
    manager = MainContextManager(
        ContextBudget(1250, reserve_tokens=100, keep_recent_tokens=360, max_summary_tokens=70),
        ModelSummarizer(model, input_limit=4000),
    )
    due = UserMessage("日程到点，记录提醒")
    history = AgentContext("system", (UserMessage("旧消息" * 160), due), ())
    result = asyncio.run(manager.prepare(history, protected_from=1))
    assert result.context.messages[-1] == due
    assert manager.state.summary == "用户想设提醒" and manager.state.compactions == 1
    original, retry = model.requests
    assert original.messages == retry.messages and not retry.tools
    assert "上次超长" in retry.system_prompt

    verbose = _Model()
    request = SummaryRequest((UserMessage("old"),), "before", 16, "main")
    with pytest.raises(SummaryError, match="exceeds max_tokens"):
        asyncio.run(ModelSummarizer(verbose, input_limit=4000).summarize(request))
    assert len(verbose.requests) == 2


def test_incremental_digest_matches_existing_json_format() -> None:
    messages = (
        UserMessage("中文"),
        AssistantMessage(tool_calls=(ToolCall("a", "test", {"z": 2, "a": 1}),),
                         provider_data={"nested": [1, None, "中文"]}),
        ToolResultMessage("a", "test", "content"),
    )
    data = json.dumps([asdict(m) for m in messages], ensure_ascii=False,
                      sort_keys=True, separators=(",", ":"), allow_nan=False)
    expected = hashlib.sha256(data.encode()).hexdigest()
    prefix = HistoryPrefix().extend(messages[:1])
    assert prefix.digest(messages[1:]) == expected == history_digest(messages)
    assert prefix.digest(()) == history_digest(messages[:1])


def _seed(store: SQLiteStore, *, cut: int = 7) -> None:
    store.register_conversation("room", "owner")
    store.register_device(Device(device_id="phone", user_id="owner"))
    store.register_device(Device(device_id="desktop", user_id="owner"))
    store.sessions.acquire_scheduler("seed")
    for i in range(5):
        store.append(EventInput(
            producer_event_id=str(i), device_id="phone", layer="conversation",
            conversation_id="room", type="user.message", payload={"text": f"input-{i}"},
            occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
        ))
        job = store.sessions.claim_next()
        assert job is not None
        # The first omitted exchange lies before the window, the second inside it.
        messages: list[Message] = list(store.sessions.get_run_messages(job.job_id))
        if i in {1, 3}:
            messages.extend([
                AssistantMessage(tool_calls=(ToolCall("old", "perception_read", {}),)),
                ToolResultMessage("old", "perception_read", "obsolete"),
            ])
        messages.append(AssistantMessage(f"answer-{i}"))
        assert store.sessions.finish_reply_attempt(
            job.job_id, messages=tuple(messages), response=f"answer-{i}"
        )
    store.sessions.release_scheduler("seed")
    visible, omitted = store.sessions.model_history("room", "owner")
    assert len(visible) == 10 and omitted == (3, 4, 9, 10)
    store._connection.execute(
        "INSERT INTO session_model_state VALUES('room',13,'old summary',?,?,1)",
        (cut, history_digest(visible[:cut])),
    )


def _active(store: SQLiteStore) -> str:
    store.sessions.acquire_scheduler("next")
    store.append(EventInput(
        producer_event_id="next", device_id="desktop", layer="conversation",
        conversation_id="room", type="user.message", payload={"text": "new"},
    ))
    job = store.sessions.claim_next(defer_input=True)
    assert job is not None
    return job.job_id


def test_window_skips_closed_runs_and_invalidates_on_external_edit(tmp_path: Path) -> None:
    path = tmp_path / "events.sqlite3"
    with SQLiteStore(path) as store:
        _seed(store)
        run = _active(store)
        window = store.sessions.resume_history(run, lambda _: True)
        assert window.audit_offset == 8
        assert window.omitted == (1, 2)
        assert window.prefix and window.prefix.count == 6
        assert isinstance(window.messages[0], UserMessage) and window.messages[0].text == "input-3"
        with patch.object(model_history, "decode_messages", wraps=decode_messages) as decode:
            warm = store.sessions.resume_history(run, lambda _: True)
            assert warm.messages == window.messages
            assert decode.call_count == 2
        # A different SQLite connection can invalidate even the already hashed prefix.
        other = sqlite3.connect(path)
        try:
            with other:
                other.execute(
                    "UPDATE dispatch_jobs SET messages=replace(messages,'input-0','edited') "
                    "WHERE seq=1"
                )
        finally:
            other.close()
        rebuilt = store.sessions.resume_history(run, lambda _: True)
        assert rebuilt.prefix is None and rebuilt.checkpoint is None
        assert isinstance(rebuilt.messages[0], UserMessage) and rebuilt.messages[0].text == "edited"
        assert store.sessions.load_context_checkpoint("room", "owner") is None
        assert store.sessions.load_model_read_count("room", "owner") == 13


@pytest.mark.parametrize("digest", ["bad", "a" * 64])
def test_invalid_checkpoint_preserves_original_inputs_and_read_count(
    tmp_path: Path, digest: str,
) -> None:
    with SQLiteStore(records_storage_path=tmp_path) as store:
        _seed(store)
        run = _active(store)
        store._connection.execute("UPDATE session_model_state SET prefix_digest=?", (digest,))
        window = store.sessions.resume_history(run, lambda _: True)
        assert window.audit_offset == 0 and len(window.messages) == 10
        assert window.checkpoint is None
        assert store.sessions.load_model_read_count("room", "owner") == 13
        assert store.sessions.load_context_checkpoint("room", "owner") is None


def test_resume_recompaction_and_restart_match_full_history(tmp_path: Path) -> None:
    async def replay(name: str, *, full: bool) -> _Model:
        db = tmp_path / name
        model = _Model()
        for start in (0, 6):
            with SQLiteStore(db, clock=lambda: datetime(2026, 1, 1, tzinfo=UTC)) as store:
                if not start:
                    _seed(store)
                gateway = EventGateway(store)
                assembler = ContextAssembler(store) if full else None
                async with RunScheduler(gateway, model.runner, assembler=assembler) as scheduler:
                    for i in range(start, start + 6):
                        endpoint = gateway.conversation.connect(
                            "phone" if i % 2 else "desktop", "room"
                        )
                        receipt = await endpoint.send(
                            f"{i} " + "hello" * 20, occurred_at=store.now_utc()
                        )
                        assert receipt.job_id
                        job = await asyncio.wait_for(scheduler.wait(receipt.job_id), 5)
                        assert job.status == "completed", job.error
                        audit = store.sessions.history("room", "owner")
                        assert len(audit) == 14 + 2 * (i + 1)
                        read = store.sessions.load_model_read_count("room", "owner")
                        assert read == len(audit) - 1
                        checkpoint = store.sessions.load_context_checkpoint("room", "owner")
                        assert checkpoint is not None
                        assert checkpoint == scheduler._runners["room"].context_checkpoint
        return model

    full = asyncio.run(replay("full.sqlite3", full=True))
    resumed = asyncio.run(replay("resumed.sqlite3", full=False))
    assert len(resumed.summaries) > 1
    assert resumed.summaries == full.summaries
    assert resumed.requests == full.requests


def test_interrupted_compaction_keeps_original_unread_boundary() -> None:
    async def run() -> None:
        model = _Model()
        manager = MainContextManager(ContextBudget(700, 50, 200, 50), model)
        before, first = UserMessage("a"), UserMessage("b")
        manager.restore_checkpoint(
            ContextCheckpoint("saved", 2, history_digest((before, first)), 1),
            prefix=HistoryPrefix().extend((before,)),
        )
        original = (first, UserMessage("mail" * 200), UserMessage("new"))
        await manager.prepare(AgentContext("", original, ()), protected_from=2)
        assert manager.state.summarized_messages == 3
        interrupted = AgentContext("", (*original, UserMessage("interrupt")), ())
        with pytest.raises(ContextLimitError):
            await manager.prepare(interrupted, protected_from=1)
        retried = await manager.prepare(interrupted, protected_from=2)
        assert retried.context.messages[-2:] == interrupted.messages[-2:]
        assert len(model.summaries) == 1

    asyncio.run(run())


@pytest.mark.parametrize("recent", [0, 400, 1250])
def test_budget_search_matches_sequential_atomic_boundaries(recent: int) -> None:
    class CustomCounter(EstimatedTokenCounter):
        """Custom counters retain the exhaustive cut search."""

    async def run() -> None:
        messages: list[Message] = []
        for i in range(25):
            messages.extend([
                UserMessage("hello " * i),
                AssistantMessage(tool_calls=(ToolCall(str(i), "lookup", {"id": i}),)),
                ToolResultMessage(str(i), "lookup", "response"),
            ])
        messages.append(UserMessage("keep this input"))
        context = AgentContext(
            "", tuple(messages), (), tail_references=(UserMessage("board"),),
            tail_anchor=len(messages) - 1,
        )
        budget = ContextBudget(1600, 100, recent, 100)
        binary = MainContextManager(budget, _Model())
        sequential = MainContextManager(budget, _Model(), token_counter=CustomCounter())
        first_unread = len(messages) - 1
        expected = await sequential.prepare(context, protected_from=first_unread)
        actual = await binary.prepare(context, protected_from=first_unread)
        assert actual == expected and actual.compacted
        assert binary.checkpoint == sequential.checkpoint
        assert actual.context.for_model().messages[-2:] == (UserMessage("board"), messages[-1])

    asyncio.run(run())


def test_small_budget_and_custom_transform_keep_complete_history(tmp_path: Path) -> None:
    async def identity(messages: tuple[Message, ...]) -> tuple[Message, ...]:
        return messages

    with SQLiteStore(records_storage_path=tmp_path) as store:
        _seed(store)
        run = _active(store)
        manager = MainContextManager(ContextBudget(700, 50, 200, 5), _Model())
        window = store.sessions.resume_history(run, manager.accepts_checkpoint)
        assert window.audit_offset == 0 and window.checkpoint is None
        assert window.messages == store.sessions.model_history("room", "owner")[0]
        runner = AgentRunner(_Model(), context_manager=manager, transform_context=identity)
        assert runner.history_checkpoint_filter is None
        assert AgentRunner(_Model()).history_checkpoint_filter is None
