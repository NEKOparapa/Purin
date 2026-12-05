import asyncio
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp.test_utils import make_mocked_request
from pydantic import ValidationError

from purin.agent import ToolContext
from purin.agent.tools.connectors.device_arguments import validate_device_arguments
from purin.agent.tools.connectors.device_calls import DeviceConnectorCalls
from purin.agent.tools.connectors.mcp import McpRequest, mcp_tool
from purin.config.models import HTTPSettings
from purin.events.ingress import EventGateway
from purin.events.storage.repositories.remote_tools import RemoteClaim
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface


@pytest.mark.parametrize(
    ("tool", "query", "display_name"),
    [
        ("coding_claude", "Claude Code", "Claude Code"),
        ("coding_codex", "ChatGPT", "ChatGPT (Codex)"),
        ("coding_antigravity", "Antigravity", "Google Antigravity"),
    ],
)
def test_coding_task_delivery(tool, query, display_name, tmp_path):
    async def run():
        now = datetime.now(UTC)
        settings = HTTPSettings.model_validate(
            {
                "enabled": True,
                "devices": [
                    {
                        "device_id": "desk",
                        "device_type": "desktop",
                        "user_id": "owner",
                        "conversation_id": "chat",
                        "token": "fixture",
                    }
                ],
            }
        )
        with SQLiteStore(clock=lambda: now) as store:
            interface = HTTPInterface(settings, EventGateway(store), environ={}, base_dir=tmp_path)
            app = interface.create_app()
            app.freeze()

            async def post(path, body):
                # Exercise the authenticated HTTP routes in process without opening a socket.
                payload = Mock(readany=AsyncMock(side_effect=[json.dumps(body).encode(), b""]))
                request = make_mocked_request(
                    "POST",
                    path,
                    payload=payload,
                    headers={
                        "Content-Type": "application/json",
                        "Authorization": "Bearer fixture",
                        "X-Device-ID": "desk",
                    },
                ).clone(scheme="https")
                response = await app._handle(request)
                assert response.status == 200, response.text
                return json.loads(response.text)

            calls = DeviceConnectorCalls(
                store,
                "chat",
                lambda: settings.devices,
                interface.device_capabilities,
                lambda: "desk",
            )
            agent_tool = mcp_tool(store, "chat", interface.connectors, calls)

            async def mcp(action, **kwargs):
                result = await agent_tool.execute(
                    McpRequest(action=action, **kwargs), ToolContext("call-1", 1, "run-1")
                )
                assert not result.is_error, result.content
                return json.loads(result.content)

            await post(
                "/v1/connectors/device-sync",
                {
                    "id": tool,
                    "name": display_name,
                    "enabled": True,
                    "config": {"tools": [tool]},
                },
            )
            claim_url = "/v1/terminal-tools/claim"
            assert await post(claim_url, {"tools": [tool]}) == {"call": None}
            (match,) = (await mcp("search", query=query))["matches"]
            provider = match["provider"]
            assert match["tool"] == tool and provider == f"{tool}@desk"
            assert f" {display_name} " in match["description"]
            schema = (await mcp("describe", provider=provider, tool=tool))["inputSchema"]
            assert schema["required"] == ["prompt"] and not schema["additionalProperties"]

            args = {"prompt": "Read the project README.\n用中文总结。"}
            receipt = (await mcp("call", provider=provider, tool=tool, args=args))["result"]
            assert receipt["status"] == "queued"
            claim = (await post(claim_url, {"tools": [tool]}))["call"]
            assert claim["id"] == receipt["id"] and claim["tool"] == tool
            assert claim["arguments"] == args
            assert claim["timeout_seconds"] == 600
            assert await post(claim_url, {"tools": [tool]}) == {"call": None}

            now += timedelta(minutes=5)
            assert store.remote_tools.expire() == 0
            completion = {
                "claim_token": claim["claim_token"],
                "status": "succeeded",
                "stdout": "项目摘要",
                "stderr": "",
                "exit_code": 0,
                "truncated": False,
            }
            result_url = f"/v1/terminal-tools/{claim['id']}/result"
            for _ in range(2):
                assert await post(result_url, completion) == {
                    "id": claim["id"],
                    "status": "succeeded",
                }
            stored = (
                await mcp(
                    "call",
                    provider="purin:receipts",
                    tool="get_call_result",
                    args={"id": claim["id"]},
                )
            )["result"]
            assert stored["status"] == "succeeded" and stored["stdout"] == "项目摘要"
            (notice,) = store.list_events("notification", user_id="owner", conversation_id="chat")
            assert notice.type == "terminal_tool.result" and notice.correlation_id == claim["id"]
            assert notice.reply_device_id == "desk" and "项目摘要" in notice.payload["text"]
            await post(claim_url, {"tools": []})
            assert (await mcp("search", query=query))["matches"] == []

    asyncio.run(run())


@pytest.mark.parametrize("tool", ["coding_claude", "coding_codex", "coding_antigravity"])
def test_coding_argument_limits(tool):
    validate_device_arguments(tool, {"prompt": "猫" * 2730 + "ab"})
    for args in [
        {},
        {"prompt": " \t\n"},
        {"prompt": "a\x00b"},
        {"prompt": "猫" * 2731},
        {"prompt": 1},
        {"prompt": "task", "cwd": "/different-project"},
        {"prompt": "task", "workspace_id": "f" * 64},
    ]:
        with pytest.raises(ValueError):
            validate_device_arguments(tool, args)


@pytest.mark.parametrize(("tool", "seconds"), [("coding_codex", 601), ("sh", 121), ("sh", 0)])
def test_tool_specific_timeout_limits(tool, seconds):
    with pytest.raises(ValidationError):
        RemoteClaim(
            id="call", tool=tool, arguments={}, timeout_seconds=seconds, claim_token="token"
        )
