import asyncio
import json
from datetime import timedelta
from functools import partial
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from purin.agent import ToolContext
from purin.agent.tools.builtin import create_builtin_tools
from purin.agent.tools.devices import DeviceToolBindings
from purin.agent.tools.registry import create_background_tools
from purin.config.models import HTTPDeviceBinding, HTTPSettings
from purin.events.ingress import EventGateway
from purin.events.integrations.connectors import ConnectorManager
from purin.events.integrations.mcp_client import McpToolInfo
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface


def invoke(tools, tool_name, *, run_id=None, **args):
    tool = tools[tool_name]
    context = ToolContext("call-1", 1, run_id)
    return asyncio.run(tool.execute(tool.parameters.model_validate(args), context))


def test_roomless_background_run_can_use_files_and_account_services(tmp_path):
    client = AsyncMock()
    client.list_tools.return_value = [McpToolInfo("count", "Count items", {"type": "object"})]
    client.call_tool.return_value = {"content": [{"type": "text", "text": "2"}]}
    with SQLiteStore() as store:
        store.register_conversation("someone-elses-room", "other")
        build = partial(
            create_background_tools, store, timezone="UTC", workspace=tmp_path,
            connectors=ConnectorManager(client), devices=None,
            builtin_tools=create_builtin_tools(tmp_path),
        )
        tools = {tool.name: tool for tool in build("owner", None)}
        assert {"read", "write", "edit", "exec", "time_query", "calendar_query"} <= tools.keys()
        assert "schedule_write" not in tools and "device_messaging" not in tools
        assert not invoke(tools, "time_query").is_error
        assert not invoke(tools, "write", path="note.txt", content="hello").is_error
        assert "hello" in invoke(tools, "read", path="note.txt").content

        setup = invoke(
            tools, "ConnectorSetup", name="Catalog", endpoint="https://example.test/mcp",
            source={"kind": "official", "foundAt": "https://example.test", "publisher": "Demo"},
        )
        connector = json.loads(setup.content)["id"]
        listing = json.loads(invoke(tools, "ConnectorList", id=connector).content)
        assert [item["id"] for item in listing["accountConnectors"]] == [connector]
        assert listing["devices"] == []
        args = dict(action="call", tool="count", args={}, provider=connector)
        response = invoke(tools, "Mcp", **args)
        assert not response.is_error
        assert json.loads(response.content) == {
            "provider": connector, "tool": "count", "result": client.call_tool.return_value,
        }
        others = {tool.name: tool for tool in build("other", None)}
        assert invoke(others, "Mcp", **args).is_error
        client.call_tool.assert_awaited_once()
        assert store.user_conversation_ids("owner") == ()


def test_background_selects_only_its_account_conversations_and_live_devices(tmp_path):
    with SQLiteStore() as store:
        http = HTTPInterface(HTTPSettings(), EventGateway(store), base_dir=tmp_path)
        build = partial(
            create_background_tools, store, "owner", timezone="UTC", workspace=tmp_path,
            connectors=http.connectors, devices=DeviceToolBindings(
                http.devices.active, http.device_capabilities, http.history_files.resolve,
            ),
        )

        def register(user, room, device):
            http.devices.register(
                HTTPDeviceBinding(
                    device_id=device, user_id=user, conversation_id=room, device_type="mobile",
                ), installation=device,
            )
            http.device_capabilities.update(device, ("device_status",))

        register("guest", "foreign", "guest-phone")
        register("owner", "first", "tablet")
        with store.agent_runs.track("owner", "perception", "activity") as run:
            def for_source(room=None):
                return {tool.name: tool for tool in build(room)}

            only = for_source()
            assert "conversation_id" not in only["schedule_write"].parameters.model_fields
            assert not invoke(only, "schedule_read", operation="list").is_error
            register("owner", "second", "phone")
            explicit = for_source("first")
            listing = json.loads(invoke(explicit, "ConnectorList").content)
            assert [device["device_id"] for device in listing["devices"]] == ["tablet"]
            with pytest.raises(ValueError, match="不属于"):
                for_source("foreign")

            tools = for_source()
            for scoped in (only, explicit, tools):
                assert "device_messaging" not in scoped
                assert "device_statuses" in scoped
            schema = tools["schedule_write"].parameters.model_json_schema()
            assert schema["properties"]["conversation_id"]["enum"] == ["first", "second"]
            assert "conversation_id" in schema["required"]
            assert "conversation_id" not in tools["ConnectorSetup"].parameters.model_fields
            with pytest.raises(ValidationError):
                invoke(tools, "schedule_read", operation="list")
            when = (store.now_utc() + timedelta(hours=1)).isoformat()
            change = dict(operation="create", title="Inspect", trigger_at=when)
            assert invoke(tools, "schedule_write", conversation_id="foreign", **change).is_error
            assert not invoke(tools, "schedule_write", conversation_id="second", **change).is_error
            for room, count in (("first", 0), ("second", 1)):
                result = invoke(tools, "schedule_read", conversation_id=room, operation="list")
                assert len(json.loads(result.content)["items"]) == count
            assert json.loads(invoke(tools, "ConnectorList").content)["devices"] == []
            args = dict(
                action="call", provider="purin:device@phone", tool="device_status", args={},
            )
            assert invoke(tools, "Mcp", run_id=run.tool_run_id, **args).is_error
            assert invoke(
                tools, "Mcp", run_id=run.tool_run_id, conversation_id="first", **args
            ).is_error
            response = invoke(
                tools, "Mcp", run_id=run.tool_run_id, conversation_id="second", **args
            )
            assert not response.is_error, response.content
            receipt = json.loads(response.content)["result"]
            with pytest.raises(LookupError):
                store.remote_tools.get(user_id="owner", conversation_id="second", id=receipt["id"])
            lookup = invoke(
                tools, "Mcp", run_id=run.tool_run_id, conversation_id="second",
                action="call", provider="purin:receipts",
                tool="get_call_result", args={"id": receipt["id"]},
            )
            assert json.loads(lookup.content)["result"]["id"] == receipt["id"]
