import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import patch

import aiohttp
import pytest

from purin.agent import AgentContext, AssistantMessage, ModelEvent
from purin.application.models import ModelSet
from purin.application.service import ConversationService
from purin.config.models import AppConfig
from purin.events.core import Device
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import build_memory_prompt
from purin.memory.prompt import memory_sections


class EchoModel:
    def __init__(self) -> None:
        self.prompts: list[str] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        self.prompts.append(context.system_prompt)
        yield AssistantMessage(text="ok")


@pytest.mark.parametrize("with_vault", [False, True])
def test_admin_agent_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, with_vault: bool
) -> None:
    password = "local-test-admin-password"
    monkeypatch.setenv("PURIN_ADMIN_PASSWORD", password)
    cfg = AppConfig.model_validate(
        {
            "interfaces": {"http": {"enabled": True, "port": 0, "admin": {"enabled": True}}},
            "tools": {"cwd": ".", "enabled": ["read"], "web": {"enabled": False}},
            "agent": {"system_prompt": "main base"},
            "subagents": [{"name": "reader", "agent": {"system_prompt": "reader base"}}],
            "model": {"api_key": "private-model-value", "extra_body": {"private": "hidden-value"}},
            "events": {
                "memory": {"user_dirs": {"local": "vault"} if with_vault else {}},
                "perception": {
                    "audio": {"storage_path": "audio"},
                    "image": {"storage_path": "images"},
                },
            },
        }
    )

    async def run() -> None:
        model = EchoModel()
        with SQLiteStore(records_storage_path=tmp_path / "records") as store:
            service = ConversationService(
                cfg, ModelSet(model, {"reader": model}), store, base_dir=tmp_path
            )
            async with service, aiohttp.ClientSession() as client:
                assert service.http is not None
                host, port = service.http.addresses[0]
                base = f"http://{host}:{port}/admin"
                trusted = {"X-Forwarded-Proto": "https"}
                for path in ("agents", "agents/snapshot", "agents/activity"):
                    async with client.get(
                        f"{base}/{path}", headers=trusted, allow_redirects=False
                    ) as response:
                        assert response.status == 303
                        assert response.headers["Location"] == "/admin/login"
                async with client.post(
                    f"{base}/login",
                    data={"password": password},
                    headers={**trusted, "Origin": f"https://{host}:{port}"},
                    allow_redirects=False,
                ) as response:
                    assert response.status == 303
                    cookie = response.cookies["__Host-purin-admin"].value
                headers = {**trusted, "Cookie": f"__Host-purin-admin={cookie}"}

                async with client.get(f"{base}/agents", headers=headers) as response:
                    assert response.status == 200
                    assert 'href="/admin/static/agent-flow.css"' in await response.text()
                async with client.get(f"{base}/agents/snapshot", headers=headers) as response:
                    assert response.status == 200
                    assert response.headers["Cache-Control"] == "private, no-store"
                    data = await response.json()
                rows = {agent["id"]: agent for agent in data["agents"]}
                assert set(rows) == {
                    "main",
                    "subagent:dynamic",
                    "subagent:reader",
                    "memory",
                    "perception",
                    *(["support"] if with_vault else []),
                }
                assert rows["perception"]["enabled"] is with_vault
                assert rows["memory"]["enabled"] is with_vault
                main_preview_tools = {tool["name"] for tool in rows["main"]["tools"]}
                assert {"subagent_control", "subagent_status"} <= main_preview_tools
                dynamic_tool_names = {tool["name"] for tool in rows["subagent:dynamic"]["tools"]}
                assert "read" in dynamic_tool_names
                assert rows["subagent:dynamic"]["model_source"] == "继承主模型"
                assert [s["id"] for s in rows["subagent:dynamic"]["prompt_sections"]] == [
                    "base",
                    "dynamic-role",
                ]
                if with_vault:
                    memory_tool_names = {tool["name"] for tool in rows["memory"]["tools"]}
                    perception_tool_names = {tool["name"] for tool in rows["perception"]["tools"]}
                    assert {
                        "memory_read",
                        "memory_write",
                        "memory_edit",
                        "perception_read",
                    } <= memory_tool_names
                    assert {
                        "memory_read",
                        "memory_write",
                        "memory_edit",
                        "perception_read",
                    } <= perception_tool_names
                    assert {
                        "memory_read",
                        "memory_write",
                        "memory_edit",
                        "perception_read",
                    } <= dynamic_tool_names
                    assert not ({"read", "write", "edit", "exec"} & memory_tool_names)
                    assert not ({"read", "write", "edit", "exec"} & perception_tool_names)
                assert rows["main"]["system_prompt"] == "main base"
                if with_vault:
                    assert [s["id"] for s in rows["main"]["prompt_sections"]] == [
                        "base",
                        "memory-safety",
                        "agent-character",
                        "about-user",
                        "note-index",
                        "memory-guidelines",
                        "support-guidance",
                    ]
                    suffix = build_memory_prompt(service.scheduler.memory_vaults["local"]).text
                    support = service.scheduler.support_worker
                    assert support is not None and rows["support"]["enabled"]
                    assert rows["main"]["assembled_prompt"] == (
                        "main base\n\n" + suffix + support.main_guidance("local")
                    )
                    assert len(rows["memory"]["prompt_sections"]) == 2
                    assert [s["id"] for s in rows["perception"]["prompt_sections"]] == [
                        "base",
                        "continuity-blackboard",
                        "continuity-daily",
                    ]
                    assert [s["id"] for s in rows["support"]["prompt_sections"]] == [
                        "support-base",
                        "support-wake",
                        "support-state",
                        "support-signals",
                        "support-memory",
                    ]
                    assert "========== [系统提示词 · system_prompt] ==========" in (
                        rows["support"]["assembled_prompt"]
                    )
                    assert "========== [启动拼接输入 · 支援工作资料] ==========" in (
                        rows["support"]["assembled_prompt"]
                    )
                    assert "## 一、运行环境与本次唤醒" in rows["support"]["assembled_prompt"]
                    assert "## 四、长期记忆与共享黑板" in rows["support"]["assembled_prompt"]
                else:
                    assert [s["id"] for s in rows["main"]["prompt_sections"]] == ["base"]
                    assert rows["main"]["assembled_prompt"] == "main base"
                assert rows["main"]["blackboard"]["enabled"] is with_vault
                assert rows["main"]["blackboard"]["path"] == "blackboard/shared.md"
                assert rows["memory"]["blackboard"] is None
                assert rows["perception"]["blackboard"] is None
                assert rows["subagent:reader"]["system_prompt"] == "reader base"
                assert rows["subagent:reader"]["tools"] == []
                assert "private-model-value" not in str(data)
                assert "hidden-value" not in str(data)
                assert store.conversation_scopes() == []

                async with client.get(f"{base}/agents/activity", headers=headers) as response:
                    light = await response.json()
                assert light["revision"] == data["revision"]
                assert all(set(agent) == {"id", "runtime"} for agent in light["agents"])

                store.register_conversation("room", "local")
                async with client.get(f"{base}/agents/snapshot", headers=headers) as response:
                    scoped = await response.json()
                assert scoped["revision"] != data["revision"]
                descriptors = {t["name"]: t for t in scoped["agents"][0]["tools"]}
                assert {
                    "device_notify",
                    "user_message",
                    "read",
                    "end_session",
                    "subagent_control",
                    "schedule_read",
                    "schedule_write",
                    "schedule_edit",
                } <= descriptors.keys()
                assert not ({"ConnectorSetup", "ConnectorCredentialSave"} & descriptors.keys())
                assert "properties" in descriptors["read"]["parameters"]
                # Viewing the architecture does not initialize a session or background task.
                assert not service._backgrounds
                service.gateway.register_device(Device(device_id="phone", user_id="local"))
                receipt = await service.gateway.conversation.connect("phone", "room").send(
                    "private chat"
                )
                assert receipt.job_id is not None
                async with asyncio.timeout(5):
                    await service.scheduler.wait(receipt.job_id)
                async with client.get(f"{base}/agents/snapshot", headers=headers) as response:
                    actual = await response.json()
                assert actual["revision"] != scoped["revision"]
                main = actual["agents"][0]
                assert main["request"]["run_id"] == receipt.job_id
                assert main["request"]["conversation"] == "room"
                assert main["request"]["user"] == "local"
                assert main["assembled_prompt"] == rows["main"]["assembled_prompt"]
                assert main["assembled_prompt"] in model.prompts
                assert main["prompt_sections"] == rows["main"]["prompt_sections"]
                assert main["configured_prompt"] == "main base"
                inspect = f"{base}/agents/inspect?role=main"
                pinned = inspect + "&request_id=" + main["request"]["id"]
                async with client.get(pinned, headers=trusted, allow_redirects=False) as resp:
                    assert resp.status == 303
                for path, status in [
                    (pinned + "&conversation=room", 400),
                    (inspect + "&request_id=unknown", 404),
                    (inspect + "&conversation=missing", 404),
                    (inspect + "&role=memory", 400),
                ]:
                    async with client.get(path, headers=headers) as resp:
                        assert resp.status == status
                if with_vault:
                    assert main["system_prompt"].startswith("main base\n\n")
                    vault = service.scheduler.memory_vaults["local"]
                    with patch.object(vault, "file_stamps", wraps=vault.file_stamps) as stamps:
                        async with client.get(f"{base}/agents/activity", headers=headers) as resp:
                            assert (await resp.json())["revision"] == actual["revision"]
                        stamps.assert_not_called()
                    await vault.write_perception_markdown(
                        "blackboard/shared.md",
                        "<!-- updated_at: 2026-12-10T08:00:00+08:00 -->\n\n"
                        "# 共享黑板\n\n正在审查架构",
                    )
                    async with client.get(f"{base}/agents/activity", headers=headers) as resp:
                        assert (await resp.json())["revision"] != actual["revision"]
                    async with client.get(f"{base}/agents/snapshot", headers=headers) as response:
                        with_board = await response.json()
                    assert with_board["revision"] != actual["revision"]
                    bb = with_board["agents"][0]["blackboard"]
                    assert bb["enabled"] is True and bb["chars"] > 0
                    assert "<shared_blackboard" in bb["rendered"]
                    assert "正在审查架构" in bb["rendered"]
                    (vault.root / "note" / "manual.md").write_text("# New", encoding="utf-8")
                    with patch("purin.application.agent_architecture.monotonic", return_value=1e12):
                        async with client.get(f"{base}/agents/activity", headers=headers) as resp:
                            assert (await resp.json())["revision"] != with_board["revision"]
                    async with client.get(inspect + "&conversation=room", headers=headers) as resp:
                        preview = await resp.json()
                    assert preview["request"] is None
                    assert "manual.md" in preview["assembled_prompt"]
                    assert "manual.md" in str(preview["prompt_sections"])
                    async with client.get(f"{base}/agents/snapshot", headers=headers) as resp:
                        unchanged = (await resp.json())["agents"][0]
                    assert unchanged["prompt_sections"] == main["prompt_sections"]
                    assert unchanged["assembled_prompt"] == main["assembled_prompt"]
                    store.register_conversation("second", "local")
                    second = await service.gateway.conversation.connect("phone", "second").send(
                        "another private chat"
                    )
                    assert second.job_id
                    async with asyncio.timeout(5):
                        await service.scheduler.wait(second.job_id)
                    async with client.get(f"{base}/agents/snapshot", headers=headers) as resp:
                        latest = (await resp.json())["agents"][0]
                    assert latest["request"]["conversation"] == "second"
                    assert latest["assembled_prompt"] == preview["assembled_prompt"]
                    assert latest["prompt_sections"] == preview["prompt_sections"]
                    async with client.get(pinned, headers=headers) as resp:
                        saved = await resp.json()
                    assert saved["request"] == main["request"]
                    assert saved["prompt_sections"] == main["prompt_sections"]
                    assert saved["assembled_prompt"] == main["assembled_prompt"]
                    assert "private chat" not in str(saved)
                    async with client.get(
                        f"{base}/agents/inspect?role=support&conversation=room",
                        headers=headers,
                    ) as resp:
                        assert resp.status == 200
                        support_preview = await resp.json()
                    assert [s["id"] for s in support_preview["prompt_sections"]] == [
                        "support-base",
                        "support-wake",
                        "support-state",
                        "support-signals",
                        "support-memory",
                    ]
                    assert "用户输入 #1" in support_preview["assembled_prompt"]
                    assert "private chat" not in str(support_preview)
                else:
                    assert main["system_prompt"] == "main base"
                assert main["runtime"]["phase"] == "idle"
                assert main["runtime"]["events"][0]["type"] == "agent_end"
                assert "private chat" not in str(actual)
                assert {t["name"] for t in main["tools"]} == descriptors.keys()

    asyncio.run(run())


def test_partial_memory_is_shown_verbatim() -> None:
    suffix = "\n\n[长期记忆参考资料]\n部分内容\n[截断]\n[/长期记忆参考资料]"
    sections = memory_sections(suffix, None)
    assert [item["content"] for item in sections] == [suffix]


def test_support_startup_plain_text_and_actual_run_preview(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class CaptureSupportModel:
        def __init__(self) -> None:
            self.inputs: list[str] = []

        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            self.inputs.append(context.messages[0].text)
            yield AssistantMessage(text="已完成巡检，暂无新增事项。")

    password = "local-test-admin-password"
    monkeypatch.setenv("PURIN_ADMIN_PASSWORD", password)
    cfg = AppConfig.model_validate(
        {
            "interfaces": {"http": {"enabled": True, "port": 0, "admin": {"enabled": True}}},
            "tools": {"cwd": ".", "enabled": ["read"], "web": {"enabled": False}},
            "model": {"api_key": "private-model-value"},
            "events": {
                "memory": {"user_dirs": {"local": "vault"}},
                "support_agent": {"enabled": True, "mode": "proactive"},
            },
        }
    )

    async def run() -> None:
        main_model = EchoModel()
        support_model = CaptureSupportModel()
        with SQLiteStore(records_storage_path=tmp_path / "records") as store:
            service = ConversationService(
                cfg,
                ModelSet(main_model, {}, support_model=support_model),
                store,
                base_dir=tmp_path,
            )
            async with service:
                store.register_conversation("room", "local")
                service.gateway.register_device(Device(device_id="phone", user_id="local"))
                chat = await service.gateway.conversation.connect("phone", "room").send(
                    "secret dialogue line"
                )
                assert chat.job_id is not None
                await service.scheduler.wait(chat.job_id)

                support = service.scheduler.support_worker
                assert support is not None
                with store._transaction():
                    store.support.enqueue(
                        "local",
                        "room",
                        "discovery",
                        "每日巡检测试",
                        store.support.now() - 1,
                        store.support.now() + 3600,
                    )
                await support.work("local", owner_id=service.scheduler._owner_id)
                assert len(support_model.inputs) == 1
                raw_input = support_model.inputs[0]
                assert "secret dialogue line" in raw_input
                assert not raw_input.lstrip().startswith("{")
                assert "\n{" not in raw_input
                assert "## 一、运行环境与本次唤醒" in raw_input
                assert "## 二、关注事项、规则与支援进展" in raw_input
                assert "## 三、会话动态与支援信号" in raw_input
                assert "## 四、长期记忆与共享黑板" in raw_input

                assert service.http is not None and service.http.agent_architecture is not None
                snap = await service.http.agent_architecture.snapshot(details=True)
                support_row = next(a for a in snap["agents"] if a["id"] == "support")
                assert support_row["request"] is not None
                assert support_row["request"]["conversation"] == "room"
                assert [s["id"] for s in support_row["prompt_sections"]] == [
                    "support-base",
                    "support-wake",
                    "support-state",
                    "support-signals",
                    "support-memory",
                ]
                assert "每日巡检测试" in support_row["assembled_prompt"]
                assert "secret dialogue line" not in str(support_row)

    asyncio.run(run())
