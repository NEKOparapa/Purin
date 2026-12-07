import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from purin.agent import (
    AgentContext,
    AssistantMessage,
    ModelEvent,
    ToolCall,
    ToolResultMessage,
    UserMessage,
)
from purin.config.models import MemorySettings
from purin.events.core import Device, EventInput
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.storage.repositories.records import RecordBatchInput, RecordInput
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


class Model:
    def __init__(self, reply: Callable[[AgentContext], AssistantMessage] | None = None) -> None:
        self.reply = reply
        self.contexts: list[AgentContext] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        self.contexts.append(context)
        yield self.reply(context) if self.reply else AssistantMessage("整理完成")


class MemoryHome:
    def __init__(self, root: Path) -> None:
        self.now = datetime(2026, 4, 10, 3, tzinfo=UTC)
        self.root = root
        self.vault = MemoryVault(root / "vault", timezone="UTC")
        self.vault.initialize()
        self.settings = MemorySettings(max_batch_chars=1024)

    def open_store(self) -> SQLiteStore:
        store = SQLiteStore(self.root / "history.db", clock=lambda: self.now,
                            records_storage_path=self.root / "records")
        store.register_conversation("room", "alice")
        store.memory.set_schedule("alice", interval_days=1, local_time="03:00", timezone="UTC")
        return store

    def diary(self, day: str, text: str) -> Path:
        path = self.vault.root / "note/daily" / f"{day}.md"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"---\nreview_at: 2026-04-10\n---\n\n{text}", encoding="utf-8")
        return path

    def worker(self, store: SQLiteStore, model: Model) -> MemoryWorker:
        return MemoryWorker(store, {"alice": self.vault}, model, self.settings, timezone="UTC")


def runs(store: SQLiteStore) -> list[tuple[int, str, str]]:
    items, cursor = store.history.browse_history(user_id="alice", conversation_id="room",
                                                 view="memoryagent", limit=100)
    assert cursor is None
    return sorted({(item.run["id"], item.run["channel"], item.run["status"])
                   for item in items if item.run is not None})


def test_one_scheduled_run_with_multiple_diaries_and_old_history(tmp_path: Path) -> None:
    home = MemoryHome(tmp_path)
    old = home.diary("2026-04-06", "古早的研发日志")
    recent = home.diary("2026-04-09", "昨天更新的研究手册")
    today = home.diary("2026-04-10", "今天仍在编辑")
    original_today = today.read_bytes()

    async def check() -> None:
        with home.open_store() as store:
            with store.agent_runs.track("alice", "memory", "daily_behavior") as prior:
                prior.append(AssistantMessage("旧版本的独立日记整理"))
            history = runs(store)
            model = Model()
            worker = home.worker(store, model)
            first, second = await asyncio.gather(
                worker.process_user("alice"), worker.process_user("alice")
            )
            assert first and not second
            assert len(model.contexts) == 1
            evidence = "\n".join(m.text for m in model.contexts[0].messages
                                 if isinstance(m, UserMessage))
            assert "古早的研发日志" in evidence and "昨天更新的研究手册" in evidence
            assert [r[1:] for r in runs(store)] == [
                ("daily_behavior", "completed"), ("maintenance", "completed"),
            ]
            assert runs(store)[0] == history[0]
            assert not old.exists()
            archived = home.vault.read_text("note/archive/daily/2026-04-06.md")
            assert "古早的研发日志" in archived and "status: archived" in archived
            assert "reviewed_hash:" in recent.read_text(encoding="utf-8")
            assert today.read_bytes() == original_today
            assert not await worker.process_user("alice")
            assert len(model.contexts) == 1

    asyncio.run(check())


def test_due_plan_without_diaries_runs_once(tmp_path: Path) -> None:
    home = MemoryHome(tmp_path)
    model = Model()
    with home.open_store() as store:
        worker = home.worker(store, model)
        assert asyncio.run(worker.process_user("alice"))
        assert not asyncio.run(worker.process_user("alice"))
        assert [r[1:] for r in runs(store)] == [("maintenance", "completed")]
        assert len(model.contexts) == 1


@pytest.mark.parametrize("final_failure", [False, True])
def test_one_disk_write_per_memory_file_or_none_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, final_failure: bool,
) -> None:
    from purin.memory import vault as vault_module

    home = MemoryHome(tmp_path)
    path = "note/guide.md"
    target = home.vault.root / path
    atomic_write = vault_module._atomic_write
    writes: list[bytes] = []

    def count_writes(file: Path, data: bytes, *, overwrite: bool = True) -> None:
        if file == target:
            writes.append(data)
        atomic_write(file, data, overwrite=overwrite)

    monkeypatch.setattr(vault_module, "_atomic_write", count_writes)

    def reply(context: AgentContext) -> AssistantMessage:
        assert not target.exists(), "Memory writes must stay private until the run succeeds"
        results = [m for m in context.messages if isinstance(m, ToolResultMessage)]
        assert all(not m.is_error for m in results)
        if not results:
            call = ToolCall("a", "memory_write", {
                "action": "create", "path": path, "content": "首次整理", "reason": "建立索引",
            })
        elif len(results) == 1:
            call = ToolCall("b", "memory_read", {"action": "read", "path": path})
        elif len(results) == 2:
            assert "首次整理" in results[-1].content
            call = ToolCall("c", "memory_write", {
                "action": "insert", "path": path, "content": "追加事项", "reason": "补充索引",
            })
        elif final_failure:
            raise RuntimeError("模型在最后一步离线")
        else:
            return AssistantMessage("完成")
        return AssistantMessage(tool_calls=(call,), finish_reason="tool_calls")

    with home.open_store() as store:
        worker = home.worker(store, Model(reply))
        if final_failure:
            asyncio.run(worker.process_user("alice"))
            assert not target.exists() and not writes
            assert [r[2] for r in runs(store)] == ["failed"]
        else:
            assert asyncio.run(worker.process_user("alice"))
            assert writes == [target.read_bytes()]
            text = target.read_text(encoding="utf-8")
            assert text.count("首次整理") == text.count("追加事项") == 1
            logs = (home.vault.root / "log").glob("*.md")
            audit = "".join(p.read_text(encoding="utf-8") for p in logs)
            assert audit.count(f"`{path}`") == 1


@pytest.mark.parametrize("read_all", [True, False])
def test_oversized_diary_read_coverage_and_failed_plan_restart(
    tmp_path: Path, read_all: bool,
) -> None:
    home = MemoryHome(tmp_path)
    source = "note/daily/2026-04-06.md"
    diary = home.diary("2026-04-06", "长日记内容。" * 800 + "资料尾部标记")
    original = diary.read_bytes()
    reads: list[ToolResultMessage] = []

    def reply(context: AgentContext) -> AssistantMessage:
        last = context.messages[-1]
        if isinstance(last, ToolResultMessage):
            assert last.name == "memory_diary_page" and not last.is_error
            reads.append(last)
            if not read_all or "资料尾部标记" in last.content:
                return AssistantMessage("结束")
        page = len(reads) + 1
        return AssistantMessage(tool_calls=(
            ToolCall(f"page-{page}", "memory_diary_page", {"path": source, "page": page}),
        ), finish_reason="tool_calls")

    async def check() -> None:
        model = Model(reply)
        with home.open_store() as store:
            worker = home.worker(store, model)
            if read_all:
                assert await worker.process_user("alice")
                assert len(reads) > 1 and not diary.exists()
                assert "资料尾部标记" in home.vault.read_text("note/archive/daily/2026-04-06.md")
                assert [r[1:] for r in runs(store)] == [("maintenance", "completed")]
            else:
                await worker.process_user("alice")
                assert len(reads) == 1 and diary.read_bytes() == original
                assert [r[1:] for r in runs(store)] == [("maintenance", "failed")]
        with home.open_store() as reopened:
            calls = len(model.contexts)
            assert not await home.worker(reopened, model).process_user("alice")
            assert len(model.contexts) == calls
            if not read_all:
                home.now += timedelta(days=1)
                next_plan = home.worker(reopened, Model())
                await next_plan.process_user("alice")
                assert [r[1:] for r in runs(reopened)] == [("maintenance", "failed")] * 2

    asyncio.run(check())


def test_concurrent_perception_edit_preserves_original(tmp_path: Path) -> None:
    home = MemoryHome(tmp_path)
    diary = home.diary("2026-04-06", "初始行为资料")
    edited = "另一轮感知刚刚写入的新内容"

    async def check() -> None:
        class EditDuringRun(Model):
            async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
                await home.vault.write_perception_markdown("note/daily/2026-04-06.md", edited)
                yield AssistantMessage("按快照整理完成")

        with home.open_store() as store:
            await home.worker(store, EditDuringRun()).process_user("alice")
            assert diary.read_text(encoding="utf-8") == edited
            assert not (home.vault.root / "note/archive/daily/2026-04-06.md").exists()
            assert not await home.worker(store, Model()).process_user("alice")

    asyncio.run(check())


def test_archive_interruption_finishes_after_restart_without_replaying_model(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home = MemoryHome(tmp_path)
    diary = home.diary("2026-04-06", "完整保留的日记")
    write = home.vault.write
    interrupted = False

    async def write_with_interruption(action: str, path: str, **kwargs: Any) -> dict[str, object]:
        nonlocal interrupted
        if action == "rename" and not interrupted:
            interrupted = True
            raise OSError("模拟归档尚未落盘")
        return await write(action, path, **kwargs)

    async def check() -> None:
        model = Model()
        with home.open_store() as store, monkeypatch.context() as patch:
            patch.setattr(home.vault, "write", write_with_interruption)
            with pytest.raises(OSError, match="模拟归档尚未落盘"):
                await home.worker(store, model).process_user("alice")
            assert interrupted and len(model.contexts) == 1
            assert diary.exists()
        with home.open_store() as reopened:
            worker = home.worker(reopened, model)
            await worker.process_user("alice")
            await worker.process_user("alice")
            assert len(model.contexts) == 1
            assert [r[1:] for r in runs(reopened)] == [("maintenance", "completed")]
            assert not diary.exists()
            archives = list((home.vault.root / "note/archive/daily").glob("*.md"))
            assert len(archives) == 1
            assert "完整保留的日记" in archives[0].read_text(encoding="utf-8")

    asyncio.run(check())


@pytest.mark.parametrize("channel", ["conversation", "record:document"])
def test_failed_input_is_not_replayed_after_restart(tmp_path: Path, channel: str) -> None:
    home = MemoryHome(tmp_path)

    def fail(context: AgentContext) -> AssistantMessage:
        if f"来源：{channel}" in context.system_prompt:
            raise RuntimeError("本次模型离线")
        return AssistantMessage("计划完成")

    async def check() -> None:
        model = Model(fail)
        with home.open_store() as store:
            store.register_device(Device(device_id="phone", user_id="alice"))
            if channel == "conversation":
                store.append(EventInput(
                    layer="conversation", type="user.message", device_id="phone",
                    conversation_id="room", producer_event_id="message-1", occurred_at=home.now,
                    payload={"text": "请记录我的日程偏好"},
                ))
            else:
                store.records.submit("phone", RecordBatchInput(
                    record_type="document",
                    items=[RecordInput(occurred_at=home.now, content="归档的会议议程")],
                ))
            await home.worker(store, model).process_user("alice")
            assert [r[2] for r in runs(store) if r[1] == channel] == ["failed"]
        with home.open_store() as reopened:
            worker = home.worker(reopened, model)
            for _ in range(3):
                await worker.process_user("alice")
            assert [r[2] for r in runs(reopened) if r[1] == channel] == ["failed"]
            assert sum(f"来源：{channel}" in c.system_prompt for c in model.contexts) == 1

    asyncio.run(check())
