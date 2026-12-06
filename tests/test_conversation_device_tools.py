import asyncio
import json
from datetime import timedelta
from itertools import count
from pathlib import Path

from purin.agent import ToolContext, ToolResult
from purin.agent.tools.devices import DeviceToolBindings
from purin.agent.tools.registry import create_conversation_tools
from purin.config.models import HTTPDeviceBinding, HTTPSettings
from purin.events.ingress import EventGateway
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface


def test_device_tools_follow_live_conversation_bindings(tmp_path: Path) -> None:
    asyncio.run(check_device_tools(tmp_path))


async def check_device_tools(tmp_path: Path) -> None:
    with SQLiteStore() as store:
        http = HTTPInterface(HTTPSettings(), EventGateway(store), base_dir=tmp_path)

        def register(device: str, user: str, room: str) -> None:
            http.devices.register(
                HTTPDeviceBinding(
                    device_id=device, user_id=user, conversation_id=room, device_type="mobile",
                ),
                installation=f"installation-{device}",
            )
            http.device_capabilities.update(device, ("device_status",))

        register("old-phone", "owner", "main")
        register("tablet", "owner", "other-room")
        register("guest-phone", "guest", "guest-room")
        tools = {
            tool.name: tool for tool in create_conversation_tools(
                store, "main", timezone="UTC", workspace=tmp_path, vault=None,
                allow_character_write=lambda: False, reply_device_id=lambda: None,
                devices=DeviceToolBindings(
                    http.devices.active, http.device_capabilities, http.history_files.resolve,
                ),
                connectors=http.connectors,
            )
        }
        call_ids = count()

        async def invoke(name: str, **args: object) -> ToolResult:
            tool = tools[name]
            return await tool.execute(
                tool.parameters.model_validate(args),
                ToolContext(call_id=str(next(call_ids)), turn=1, run_id="run"),
            )

        async def check_lists(device: str) -> str:
            statuses = json.loads((await invoke("device_statuses")).content)["devices"]
            assert {row["device_id"]: row["can_notify"] for row in statuses} == {
                device: True, "tablet": False,
            }
            devices = json.loads((await invoke("ConnectorList")).content)["devices"]
            assert [row["device_id"] for row in devices] == [device]
            provider = devices[0]["connectors"][0]["provider"]
            search = await invoke("Mcp", action="search", query="device_status")
            matches = json.loads(search.content)["matches"]
            found = [(row["provider"], row["tool"]) for row in matches]
            assert found == [(provider, "device_status")]
            return provider

        previous = await check_lists("old-phone")
        http.devices.archive("old-phone")
        register("new-phone", "owner", "main")
        current = await check_lists("new-phone")

        for provider in (previous, "purin:device@tablet", "purin:device@guest-phone"):
            assert (await invoke("Mcp", action="list", provider=provider)).is_error
            denied = await invoke(
                "Mcp", action="call", provider=provider, tool="device_status", args={},
            )
            assert denied.is_error

        description = await invoke("Mcp", action="describe", provider=current, tool="device_status")
        assert not description.is_error and json.loads(description.content)["provider"] == current
        invocation = await invoke(
            "Mcp", action="call", provider=current, tool="device_status", args={},
        )
        assert not invocation.is_error
        receipt = json.loads(invocation.content)["result"]
        assert receipt["status"] == "queued" and receipt["device_id"] == "new-phone"
        claim = store.remote_tools.claim(
            user_id="owner", conversation_id="main", device_id="new-phone",
            tools=("device_status",),
        )
        assert claim is not None and claim.id == receipt["id"]

        # A bound phone can still receive a scheduled notification after going offline.
        http.device_capabilities.forget("new-phone")
        reminder = {
            "action": "notify", "title": "Reminder", "body": "Hello",
            "notify_at": (store.now_utc() + timedelta(hours=1)).isoformat(),
        }
        for device in ("old-phone", "tablet", "guest-phone"):
            assert (await invoke("device_messaging", targets=[device], **reminder)).is_error
        notice = await invoke("device_messaging", targets=["new-phone"], **reminder)
        assert not notice.is_error and json.loads(notice.content)["targets"] == ["new-phone"]
