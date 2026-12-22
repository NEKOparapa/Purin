"""Check the prompt sent to the main model and both admin inspection modes."""

import asyncio
from secrets import token_urlsafe

import pytest

from purin.agent import AssistantMessage
from purin.config.models import AppConfig, SupportAgentSettings
from purin.events.core.types import Device
from purin.events.runtime.context import ContextAssembler
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault, build_memory_prompt
from purin.memory.prompt import memory_sections


def test_main_memory_sections(tmp_path):
    vault = MemoryVault(tmp_path)
    vault.initialize()
    vault.initialize_templates()
    text = build_memory_prompt(vault).text
    assert "记忆使用指南" not in text
    assert "以下文件是有来源的参考资料" not in text
    assert (
        "以下文件是有来源的参考资料" in build_memory_prompt(vault, include_source_notice=True).text
    )
    assert [s["id"] for s in memory_sections(text, None)] == [
        "agent-character",
        "about-user",
        "note-index",
    ]
    assert memory_sections(text[:-10], None)[0]["id"] == "memory-fragment"


def test_tool_instructions_follow_available_tools(tmp_path):
    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        assembler = ContextAssembler(store)
        assert not assembler.main_tool_guide("u", set())
        tools = {"schedule_write", "schedule_read", "schedule_edit"}
        guide = assembler.main_tool_guide("u", tools)
        assert 'recipient="main"' in guide and "support" not in guide
        assert "subagent_control" not in guide and "notify_device" not in guide
        store.support.configure(SupportAgentSettings(), {"u"})
        assert 'recipient="support"' in assembler.main_tool_guide("u", tools)
        store.support.configure(SupportAgentSettings(mode="observe"), {"u"})
        assert 'recipient="support"' not in assembler.main_tool_guide("u", tools)


@pytest.mark.parametrize("enabled", [None, [], ["read"]])
def test_admin_preview_matches_main_run(tmp_path, monkeypatch, enabled):
    pytest.importorskip("aiohttp")
    pytest.importorskip("segno")
    from purin.application.agent_architecture import AgentArchitecture
    from purin.application.models import ModelSet
    from purin.application.service import ConversationService
    from purin.events.runtime.memory_agent import MEMORY_SYSTEM_PROMPT

    monkeypatch.setenv("PURIN_ADMIN_PASSWORD", token_urlsafe(24))
    cfg = AppConfig.model_validate(
        {
            "interfaces": {"http": {"enabled": True, "admin": {"enabled": True}}},
            "events": {"memory": {"user_dirs": {"u": "user"}, "records_storage_path": "records"}},
            "agent": {"system_prompt": "主会话"},
            "tools": {"cwd": "."} if enabled is None else {"cwd": ".", "enabled": enabled},
            "subagents": [{"name": "helper", "tools": {"cwd": "unused"}}],
        }
    )
    prompts = []

    class Model:
        async def stream(self, context):
            prompts.append(context.system_prompt)
            yield AssistantMessage("OK")

    async def run(store):
        service = ConversationService(
            cfg, ModelSet(Model(), {"helper": Model()}), store, base_dir=tmp_path
        )
        service.gateway.register_device(Device(device_id="test", user_id="u"))
        service.gateway.register_conversation("room", "u")
        await service.start(listen=False)
        try:
            arch = AgentArchitecture(service)
            memory = await arch.inspect("memory", request_id=None, conversation="room")
            assert memory["assembled_prompt"] == MEMORY_SYSTEM_PROMPT
            parts = memory["prompt_sections"]
            assert [p["id"] for p in parts] == [
                "base", "understanding", "revision", "usage", "memory-scope", "tools",
                "memory-format",
            ]
            assert parts[-1]["title"] == "记忆文件规范"
            assert "测试条件" in parts[2]["content"]
            assert "只读" in parts[4]["content"]
            assert "Frontmatter" in parts[-1]["content"]
            assert "\n\n".join(
                p["content"] if p["id"] == "base" else f"## {p['title']}\n{p['content']}"
                for p in parts
            ) == memory["assembled_prompt"]
            assert memory["working_directory"] is None
            perception = await arch.inspect("perception", request_id=None, conversation="room")
            assert perception["working_directory"] is None
            assert "## 工作目录" not in perception["assembled_prompt"]
            preview = await arch.inspect("main", request_id=None, conversation="room")
            root = tmp_path / "workspaces" / "u"
            assert preview["working_directory"] == str(root / "main")
            host = {"read", "write", "edit", "exec"}
            active = host if enabled is None else set(enabled)
            assert {t["name"] for t in preview["tools"]} & host == active
            for details in (memory, perception):
                assert host.isdisjoint(t["name"] for t in details["tools"])
            for role in ("subagent:dynamic", "subagent:helper", "support"):
                details = await arch.inspect(role, request_id=None, conversation="room")
                expected = str(root / ("support" if role == "support" else "main"))
                assert details["working_directory"] == expected
                assert details["assembled_prompt"].count(expected) == 1
                assert "workspace" in {s["id"] for s in details["prompt_sections"]}
                names = {tool["name"] for tool in details["tools"]}
                assert "workspace" not in names
                assert names & host == (set() if role == "subagent:helper" else active)
                if "exec" in names:
                    command = next(tool for tool in details["tools"] if tool["name"] == "exec")
                    assert expected in command["description"]
            assert {p.name for p in root.iterdir()} == {"main", "support"}
            endpoint = service.gateway.conversation.connect("test", "room")
            receipt = await endpoint.send("今天有什么安排？")
            job = await asyncio.wait_for(service.scheduler.wait(receipt.job_id), timeout=5)
            assert job.status == "completed"
            request = service.agent_activity.requests("main")[0]
            store.support.configure(SupportAgentSettings(enabled=False), {"u"})
            actual = await arch.inspect("main", request_id=request.id, conversation=None)
            assert actual["assembled_prompt"] == preview["assembled_prompt"] == prompts[0]
            assert actual["prompt_sections"] == preview["prompt_sections"]
            assert {t["name"] for t in actual["tools"]} & host == active
            sections = {item["id"]: item["content"] for item in actual["prompt_sections"]}
            assert list(sections) == [
                "base",
                "workspace",
                "tool-guide",
                "agent-character",
                "about-user",
                "note-index",
            ]
            for name in (
                "subagent_control",
                "subagent_status",
                "schedule_read",
                "schedule_write",
                "schedule_edit",
                "notify_device",
                'recipient="support"',
            ):
                assert name in sections["tool-guide"]
            assert prompts[0].count("## 工具说明") == 1
            latest = await arch.inspect("main", request_id=None, conversation="room")
            assert 'recipient="support"' not in latest["assembled_prompt"]
        finally:
            await service.aclose()

    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        asyncio.run(run(store))
