import asyncio
import json
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from pydantic import BaseModel

from purin.agent import AssistantMessage, Tool, ToolCall, ToolContext
from purin.agent.tools.memory import (
    MemoryEditInput,
    MemoryReadInput,
    MemoryWriteInput,
    create_memory_tools,
)
from purin.config.models import MemorySettings
from purin.events.runtime.memory_agent import MemoryAgentRunner
from purin.memory.vault import MemoryVault


def test_three_memory_tool_schemas_are_clean() -> None:
    read_schema = MemoryReadInput.model_json_schema()
    write_schema = MemoryWriteInput.model_json_schema()
    edit_schema = MemoryEditInput.model_json_schema()
    assert "expected_hash" not in write_schema["properties"]
    assert "expected_hash" not in edit_schema["properties"]
    assert write_schema["required"] == ["path"]
    assert edit_schema["required"] == ["path", "edits"]
    assert "path" in read_schema["properties"]


def test_memory_read_write_edit_three_tools_and_auto_updated_at(tmp_path: Path) -> None:
    async def run() -> None:
        vault_dir = tmp_path / "memory" / "local"
        vault = MemoryVault(vault_dir, timezone="Asia/Shanghai")
        vault.initialize()
        read, write, edit = create_memory_tools(vault, actor="memory_agent", channel="maintenance")
        assert (read.name, write.name, edit.name) == ("memory_read", "memory_write", "memory_edit")
        ctx = ToolContext("test", 1)

        async def do_write(path: str, **fields: object):
            args = {"path": path, **fields}
            return await write.execute(write.parameters.model_validate(args), ctx)

        async def do_edit(path: str, edits: list[dict[str, str]], reason: str = ""):
            args = {"path": path, "edits": edits, "reason": reason}
            return await edit.execute(edit.parameters.model_validate(args), ctx)

        async def do_read(**fields: object):
            result = await read.execute(read.parameters.model_validate(fields), ctx)
            assert not result.is_error
            return json.loads(result.content)

        source = "note/topic.md"
        initial = (
            "---\n"
            'title: "主题笔记"\n'
            'summary: "旧摘要"\n'
            'tags: ["project"]\n'
            "status: active\n"
            "updated_at: 2026-12-01\n"
            'sources: ["conversation"]\n'
            "---\n\n"
            "# 主题笔记\n\n"
            "## 摘要\n\n旧摘要正文\n\n"
            "## 详细记录\n\n- 第一条记录\n"
        )
        # Create via memory_write with just path + content
        res = await do_write(source, content=initial)
        assert not res.is_error
        today_str = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
        assert f"updated_at: {today_str}" in vault.read_text(source)

        # Direct read with only {"path": source} (default action='read') and root list with {}
        listing = await do_read()
        assert any(item["path"] == source for item in listing)
        assert "旧摘要正文" in (await do_read(path=source))["content"]

        # Reset updated_at to an old date on disk to verify memory_edit refreshes it automatically
        vault.resolve(source).write_text(initial, encoding="utf-8")

        # Multi-edit via memory_edit in a single call
        res = await do_edit(
            source,
            edits=[
                {"old_text": 'summary: "旧摘要"', "new_text": 'summary: "新摘要"'},
                {
                    "old_text": "- 第一条记录",
                    "new_text": "- 第一条记录\n- 第二条记录",
                },
            ],
        )
        assert not res.is_error
        edited = vault.read_text(source)
        assert 'summary: "新摘要"' in edited
        assert "- 第二条记录" in edited
        assert f"updated_at: {today_str}" in edited

        # Consecutive memory_edit calls succeed without hash conflicts
        res1 = await do_edit(
            source,
            edits=[{"old_text": "旧摘要正文", "new_text": "更新后的摘要正文"}],
        )
        res2 = await do_edit(
            source,
            edits=[{"old_text": "- 第二条记录", "new_text": "- 第二条记录（已核实）"}],
            reason="补充核实状态",
        )
        assert not res1.is_error and not res2.is_error
        assert "更新后的摘要正文" in (await do_read(path=source))["content"]
        assert "第二条记录（已核实）" in vault.read_text(source)

        # Overlapping or missing edits fail cleanly without corrupting the file
        before_bad = vault.read_text(source)
        assert (await do_edit(source, [{"old_text": "不存在的片段", "new_text": "x"}])).is_error
        assert (
            await do_edit(
                source,
                [
                    {"old_text": "更新后的摘要正文", "new_text": "A"},
                    {"old_text": "摘要正文", "new_text": "B"},
                ],
            )
        ).is_error
        assert vault.read_text(source) == before_bad

        # Archive via rename and soft-delete via delete
        archived = "note/archive/topic.md"
        assert not (await do_write(source, action="rename", new_path=archived)).is_error
        assert not vault.resolve(source).exists()
        assert vault.resolve(archived).exists()

        assert not (await do_write(archived, action="delete")).is_error
        assert not vault.resolve(archived).exists()
        assert list((vault_dir / ".trash").glob("*topic.md"))

        audit = next((vault_dir / "log").glob("*.md")).read_text(encoding="utf-8")
        assert "补充核实状态" in audit

    asyncio.run(run())


def test_sandbox_allows_all_files_inside_vault_and_blocks_outside(tmp_path: Path) -> None:
    async def run() -> None:
        outside = tmp_path / "outside.md"
        outside.write_text("host secret", encoding="utf-8")
        vault_dir = tmp_path / "memory" / "local"
        vault = MemoryVault(vault_dir)
        vault.initialize()

        read, write, edit = create_memory_tools(vault, actor="memory_agent", channel="maintenance")
        ctx = ToolContext("test", 1)

        # Any path escaping memory/local/ or touching hidden directories is strictly rejected
        for escaped in (
            "../outside.md",
            "../../outside.md",
            str(outside),
            "/etc/passwd",
            "note/../../outside.md",
            ".git/config",
            "note/.hidden.md",
        ):
            r_res = await read.execute(read.parameters.model_validate({"path": escaped}), ctx)
            w_res = await write.execute(
                write.parameters.model_validate({"path": escaped, "content": "x"}),
                ctx,
            )
            e_res = await edit.execute(
                edit.parameters.model_validate(
                    {"path": escaped, "edits": [{"old_text": "host", "new_text": "pwn"}]}
                ),
                ctx,
            )
            assert r_res.is_error and w_res.is_error and e_res.is_error

        # All files and subdirectories inside memory/local/ are writable & editable
        for inside in (
            "note/daily/2026-12-08.md",
            "note/archive/daily/2026-12-08.md",
            "blackboard/shared.md",
            "log/2026-12-10.md",
            "agent-character/character.md",
            "README.md",
            "custom/memo.md",
        ):
            res = await write.execute(
                write.parameters.model_validate({"path": inside, "content": f"内容：{inside}"}),
                ctx,
            )
            assert not res.is_error
            e_res = await edit.execute(
                edit.parameters.model_validate(
                    {
                        "path": inside,
                        "edits": [{"old_text": "内容：", "new_text": "已编辑："}],
                    }
                ),
                ctx,
            )
            assert not e_res.is_error
            assert vault.read_text(inside) == f"已编辑：{inside}"

        # Deleting a log file inside memory/local/ moves it to .trash without recreating it
        del_log = await write.execute(
            write.parameters.model_validate({"action": "delete", "path": "log/2026-12-10.md"}),
            ctx,
        )
        assert not del_log.is_error
        assert not vault.resolve("log/2026-12-10.md").exists()

        # Directory trailing '/' works for listing; file trailing '/' and '//' give clear errors
        assert [row["path"] for row in vault.list_files("note/")] == [
            row["path"] for row in vault.list_files("note")
        ]
        list_res = await read.execute(
            read.parameters.model_validate({"action": "list", "path": "note/"}),
            ctx,
        )
        read_dir_res = await read.execute(
            read.parameters.model_validate({"path": "note/"}),
            ctx,
        )
        assert not list_res.is_error and not read_dir_res.is_error
        assert json.loads(list_res.content) == json.loads(read_dir_res.content)

        support_slash = await read.execute(
            read.parameters.model_validate({"action": "list", "path": "support/"}),
            ctx,
        )
        assert support_slash.is_error and "Private support memory" in support_slash.content

        with pytest.raises(ValueError, match="must not end with '/'"):
            vault.read("note/daily/2026-12-08.md/")
        with pytest.raises(ValueError, match="empty segments"):
            vault.list_files("note//")
        with pytest.raises(ValueError, match="empty segments"):
            vault.read("note//2026-12-08.md")

        # Secret/password guard remains enforced
        secret_res = await write.execute(
            write.parameters.model_validate(
                {"path": "note/server.md", "content": "云主机密码：iBGgzeQ["}
            ),
            ctx,
        )
        assert secret_res.is_error
        assert not vault.resolve("note/server.md").exists()
        assert outside.read_text(encoding="utf-8") == "host secret"

    asyncio.run(run())


@pytest.mark.parametrize("covered", [False, True])
def test_runner_persists_direct_writes_and_checks_diary_coverage(
    tmp_path: Path, covered: bool
) -> None:
    vault = MemoryVault(tmp_path / "memory" / "local")
    vault.initialize()
    target = "note/new.md"

    class Model:
        def __init__(self) -> None:
            self.turn = 0

        async def stream(self, context):
            self.turn += 1
            if self.turn == 1:
                names = [tool.name for tool in context.tools]
                assert names.count("event_query") == 1 and "perception_read" not in names
                call = ToolCall("find", "memory_read", {"path": "note/miss.md"})
            elif self.turn == 2:
                call = ToolCall("create", "memory_write", {"path": target, "content": "初始草稿"})
            elif self.turn == 3:
                call = ToolCall(
                    "patch",
                    "memory_edit",
                    {
                        "path": target,
                        "edits": [{"old_text": "初始草稿", "new_text": "已落盘内容"}],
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

    def check() -> None:
        if not covered:
            raise ValueError("unread page")

    model = Model()
    runner = MemoryAgentRunner(
        model,
        vault,
        MemorySettings(),
        event_query=Tool("event_query", "test", EmptyArgs, unused),
    )
    task = runner.run("maintenance", "整理", today=date(2026, 12, 8), validate_before_commit=check)
    if covered:
        asyncio.run(task)
    else:
        with pytest.raises(ValueError, match="unread page"):
            asyncio.run(task)
    assert vault.read_text(target) == "已落盘内容"
    assert model.turn == 4
