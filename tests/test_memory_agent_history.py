import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

from purin.agent import AgentContext, AssistantMessage, ToolCall, ToolResultMessage
from purin.config.models import MemorySettings
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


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
