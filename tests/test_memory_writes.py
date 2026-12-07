import asyncio
import json
from datetime import date
from pathlib import Path

import pytest
from pydantic import BaseModel

from purin.agent import AssistantMessage, Tool, ToolCall, ToolContext, ToolResultMessage
from purin.agent.tools.memory.maintenance import MaintenanceEdits
from purin.config.models import MemorySettings
from purin.events.runtime.memory_agent import MemoryAgentRunner, _unresolved_writes
from purin.memory.vault import MaintenanceEdit, MemoryConflictError, MemoryVault


def test_maintenance_stages_and_merges_authorized_writes(tmp_path: Path) -> None:
    async def run() -> None:
        vault = MemoryVault(tmp_path)
        vault.initialize()
        source = "note/topic.md"
        daily = "note/daily/2026-12-05.md"
        archived = "note/archive/topic.md"
        vault.resolve(source).write_bytes(b"alpha\nbeta\n")
        edits = MaintenanceEdits(vault)
        read, write = edits.tools()
        ctx = ToolContext("test", 1)

        async def stage(action: str, path: str = source, **fields):
            args = {"action": action, "path": path, "reason": "整理已有资料", **fields}
            return await write.execute(write.parameters.model_validate(args), ctx)

        async def view(path: str, **fields):
            args = {"action": "read", "path": path, **fields}
            result = await read.execute(read.parameters.model_validate(args), ctx)
            assert not result.is_error
            return json.loads(result.content)

        assert (await stage("insert", content="gamma")).is_error
        await view(source, end_line=1)
        assert (await stage("insert", content="gamma")).is_error
        await view(source, start_line=2)
        assert not (await stage("replace", old_text="alpha", new_text="one")).is_error
        assert (await stage("replace", old_text="missing", new_text="wrong")).is_error
        assert not (await stage("insert", content="three")).is_error
        assert "one" in (await view(source))["content"]
        assert (await stage("rename", new_path=daily)).is_error
        assert (await stage("create", "note/archive/daily/protected.md", content="x")).is_error
        assert not (await stage("rename", new_path=archived)).is_error
        assert "three" in (await view(archived))["content"]
        assert vault.read_text(source) == "alpha\nbeta\n"
        assert not vault.resolve(archived).exists()
        await edits.commit()
        assert not vault.resolve(source).exists()
        assert vault.read_text(archived) == "one\nbeta\nthree"
        audit = next((tmp_path / "log").glob("*.md")).read_text(encoding="utf-8")
        assert audit.count("## ") == 1
        assert "| rename |" in audit

    asyncio.run(run())


def test_conflict_preserves_other_files_and_long_lines_can_be_fully_read(tmp_path: Path) -> None:
    async def run() -> None:
        vault = MemoryVault(tmp_path)
        vault.initialize()
        path, other = "note/long.md", "note/new.md"
        text = "甲" * 30000 + "\nlast"
        vault.resolve(path).write_text(text, encoding="utf-8")
        edits = MaintenanceEdits(vault)
        read, write = edits.tools()
        ctx = ToolContext("test", 1)

        async def stage(action: str, target: str, **fields):
            return await write.execute(
                write.parameters.model_validate(
                    {
                        "action": action,
                        "path": target,
                        "reason": "合并修改",
                        **fields,
                    }
                ),
                ctx,
            )

        assert not (await stage("create", other, content="draft")).is_error
        start, column = 1, 1
        pages = 0
        while start:
            receipt = await read.execute(
                read.parameters.model_validate(
                    {
                        "action": "read",
                        "path": path,
                        "start_line": start,
                        "start_column": column,
                    }
                ),
                ctx,
            )
            assert not receipt.is_error
            page = json.loads(receipt.content)
            start, column = page["next_line"], page["next_column"] or 1
            pages += 1
        assert pages > 1
        assert not (await stage("replace", path, old_text="last", new_text="after")).is_error
        vault.resolve(path).write_text("人工修改", encoding="utf-8")
        with pytest.raises(MemoryConflictError):
            await edits.commit()
        assert not vault.resolve(other).exists()
        assert vault.read_text(path) == "人工修改"
        assert not list((tmp_path / "log").glob("*.md"))

    asyncio.run(run())


def test_corrected_writes_clear_only_their_own_failures() -> None:
    def attempt(path: str, call_id: str, error: bool, action: str = "insert"):
        call = ToolCall(call_id, "memory_write", {"path": path, "action": action})
        return [
            AssistantMessage(tool_calls=(call,)),
            ToolResultMessage(call.id, call.name, "", error),
        ]

    failed = attempt("note/a.md", "first", True)
    assert _unresolved_writes(failed + attempt("note/b.md", "second", False))
    assert _unresolved_writes(failed + attempt("note/a.md", "second", False, action="delete"))
    assert not _unresolved_writes(failed + attempt("note/a.md", "corrected", False))


@pytest.mark.parametrize("covered", [False, True])
def test_runner_waits_for_required_source_coverage(tmp_path: Path, covered: bool) -> None:
    vault = MemoryVault(tmp_path)
    vault.initialize()
    target = "note/new.md"

    class Model:
        def __init__(self):
            self.turn = 0

        async def stream(self, context):
            self.turn += 1
            assert not vault.resolve(target).exists()
            if self.turn == 1:
                call = ToolCall("find", "memory_read", {"action": "read", "path": "note/miss.md"})
            elif self.turn == 2:
                call = ToolCall(
                    "stage",
                    "memory_write",
                    {
                        "action": "create",
                        "path": target,
                        "reason": "主题整理",
                        "content": "内容",
                    },
                )
            else:
                yield AssistantMessage("完成")
                return
            yield AssistantMessage(tool_calls=(call,), finish_reason="tool_calls")

    async def unused(args, ctx):
        raise AssertionError("unexpected auxiliary tool call")

    class EmptyArgs(BaseModel):
        pass

    def check():
        assert not vault.resolve(target).exists()
        if not covered:
            raise ValueError("unread page")

    model = Model()
    runner = MemoryAgentRunner(
        model,
        vault,
        MemorySettings(),
        perception_read=Tool("perception_read", "test", EmptyArgs, unused),
    )
    task = runner.run("maintenance", "整理", today=date(2026, 12, 8), validate_before_commit=check)
    if covered:
        asyncio.run(task)
        assert vault.read_text(target) == "内容"
    else:
        with pytest.raises(ValueError, match="unread page"):
            asyncio.run(task)
        assert not vault.resolve(target).exists()
    assert model.turn == 3


def test_commit_rolls_back_files_and_audit_after_failure(tmp_path: Path) -> None:
    vault = MemoryVault(tmp_path)
    vault.initialize()
    vault.resolve("note/a.md").write_bytes(b"original")
    changes = [
        MaintenanceEdit("note/a.md", "original", "note/b.md", "merged", "合并归档"),
        MaintenanceEdit("log/invalid.md", None, "log/invalid.md", "invalid", "无效目标"),
    ]
    with pytest.raises(PermissionError):
        asyncio.run(vault.commit_maintenance(changes))
    assert vault.read_text("note/a.md") == "original"
    assert not vault.resolve("note/b.md").exists()
    assert not list((tmp_path / "log").glob("*.md"))
