import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from purin.agent import AgentContext, AssistantMessage, ToolCall, ToolResultMessage
from purin.application.models import ModelSet
from purin.application.service import ConversationService
from purin.config import AppConfig
from purin.events.storage.sqlite import SQLiteStore


class ToolProbe:
    def __init__(self) -> None:
        self.names: set[str] = set()
        self.results: dict[str, ToolResultMessage] = {}
        self.received_results = asyncio.Event()

    async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
        self.names = {tool.name for tool in context.tools}
        if isinstance(context.messages[-1], ToolResultMessage):
            self.results = {
                item.name: item for item in context.messages if isinstance(item, ToolResultMessage)
            }
            self.received_results.set()
            yield AssistantMessage("已核对工具。")
            return
        calls = (
            ToolCall("time", "time_query", {}),
            ToolCall("schedule", "schedule_read", {"operation": "list"}),
            ToolCall("devices", "device_statuses", {}),
            ToolCall("connectors", "ConnectorList", {}),
            ToolCall("file", "read", {"path": "example.txt"}),
            ToolCall("command", "exec", {"command": "echo command-result"}),
            ToolCall("web", "web_fetch", {"url": "https://example.com/page"}),
        )
        yield AssistantMessage(tool_calls=tuple(call for call in calls if call.name in self.names))


@pytest.mark.parametrize("full_config", [True, False])
def test_service_exposes_configured_tools_to_each_agent(
    tmp_path: Path, full_config: bool,
) -> None:
    asyncio.run(check_service_tools(tmp_path, full_config))


async def check_service_tools(tmp_path: Path, full_config: bool) -> None:
    async def fetch(_: web.Request) -> web.Response:
        return web.json_response({"title": "页面", "content": "网页回执"})

    upstream = web.Application()
    upstream.router.add_post("/tools/fetch", fetch)
    (tmp_path / "example.txt").write_text("文件回执", encoding="utf-8")
    now = datetime(2026, 2, 1, 3, tzinfo=UTC)
    async with TestServer(upstream) as server:
        config = AppConfig.model_validate({
            "events": {
                "slices": {"timezone": "UTC"},
                "memory": {"user_dirs": {"owner": "vault"}},
                "perception_agent": {"bucket_threshold": 1, "debounce_seconds": 0},
            },
            "interfaces": {"http": {"enabled": True, "port": 0, "devices": [{
                "device_id": "test-phone", "device_type": "mobile", "user_id": "owner",
                "conversation_id": "room", "token": "test-token",
            }]}},
            "subagents": [{"name": "helper"}],
            "tools": {
                "cwd": ".",
                **({} if full_config else {"enabled": ["read"]}),
                "web": {"enabled": full_config, "api_key": "fixture",
                        "base_url": str(server.make_url("/"))},
            },
        })
        main, perception, memory = ToolProbe(), ToolProbe(), ToolProbe()
        models = ModelSet(main, {"helper": main}, perception_model=perception, memory_model=memory)
        with SQLiteStore(clock=lambda: now) as store:
            store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
            async with ConversationService(config, models, store, base_dir=tmp_path) as service:
                source = service.gateway.perception.connect("test-phone", conversation_id="room")
                await source.observe("activity", "测试工具", occurred_at=now)
                chat = service.gateway.conversation.connect("test-phone", "room")
                request = await chat.send("测试工具")
                assert request.job_id is not None
                async with asyncio.timeout(15):
                    job = await service.scheduler.wait(request.job_id)
                    assert job.status == "completed", job.error
                    await asyncio.gather(
                        perception.received_results.wait(), memory.received_results.wait(),
                    )

    common = {
        "read", "time_query", "calendar_query", "schedule_read", "schedule_write",
        "device_statuses",
        "ConnectorList", "ConnectorSetup", "ConnectorCredentialSave", "Mcp",
    }
    if full_config:
        common.update({"write", "edit", "exec", "web_search", "web_fetch"})
    assert perception.names == common | {"perception_read"}
    assert memory.names == common | {"memory_read", "memory_write", "perception_read"}
    assert main.names == common | {
        "memory_read", "memory_write", "quick_reply", "end_session", "device_messaging",
        "subagent_control", "subagent_status",
    }
    for model in (main, perception, memory):
        assert all(not receipt.is_error for receipt in model.results.values()), model.results
        assert "文件回执" in model.results["read"].content
        assert "test-phone" in model.results["device_statuses"].content
        assert "test-phone" in model.results["ConnectorList"].content
        assert "2026-02-01" in model.results["time_query"].content
        assert "UTC" in model.results["schedule_read"].content
        if full_config:
            assert "command-result" in model.results["exec"].content
            assert "网页回执" in model.results["web_fetch"].content
