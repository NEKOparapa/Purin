import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from purin.agent import AgentContext, AssistantMessage, ModelEvent, ToolContext
from purin.agent.tools.connectors import ConnectorListRequest
from purin.application.models import ModelSet
from purin.application.service import ConversationService
from purin.config.models import AppConfig, HTTPDeviceBinding
from purin.events.storage.sqlite import SQLiteStore


class UnusedModel:
    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        yield AssistantMessage(text="ok")


def test_device_and_connector_changes_reach_existing_tools(tmp_path: Path) -> None:
    config = AppConfig.model_validate(
        {
            "interfaces": {"http": {"enabled": True, "port": 0}},
            "tools": {"cwd": ".", "enabled": ["read"], "web": {"enabled": False}},
            "events": {
                "memory": {"user_dirs": {"local": "vault"}},
                "perception": {
                    "image": {"storage_path": "images"},
                    "audio": {"storage_path": "audio"},
                },
            },
        }
    )

    async def run() -> None:
        with SQLiteStore(records_storage_path=tmp_path / "records") as store:
            store.register_conversation("room", "local")
            service = ConversationService(
                config, ModelSet(UnusedModel(), {}), store, base_dir=tmp_path
            )
            dynamic = {t.name for t in service.preview_dynamic_subagent_tools("local")}
            assert {"read", "memory_read"} <= dynamic
            assert not {"perception_read", "event_query"} & dynamic
            assert (
                not {"device_notify", "user_message", "end_session", "ConnectorList", "Mcp"}
                & dynamic
            )

            async with service:
                http = service.http
                assert http is not None
                assert http.connectors is http.device_service.connectors
                assert http.device_service.bindings.resolve_history == http.history_files.resolve
                scheduler = service.scheduler
                main = {t.name: t for t in service.preview_conversation_tools("local", "room")}
                inbox = {"user_inbox_write", "user_inbox_read", "user_inbox_edit"}
                assert inbox <= main.keys()
                assert {"memory_read", "event_query", "Mcp", "schedule_edit"} <= main.keys()
                assert not {"memory_write", "memory_edit"} & main.keys()
                assert not inbox & dynamic
                assert {
                    "device_notify",
                    "user_message",
                    "end_session",
                    "schedule_write",
                } <= main.keys()
                assert not {"device_messaging", "user_ask", "quick_reply"} & main.keys()
                connectors = [main["ConnectorList"]]
                for worker in (scheduler.memory_worker, scheduler.perception_worker):
                    assert worker is not None and worker.tool_factory is not None
                    tools = {t.name: t for t in worker.tool_factory("local", "room")}
                    assert not {"device_notify", "user_message", "end_session"} & tools.keys()
                    assert "schedule_read" in tools
                    assert not inbox & tools.keys()
                    if worker is scheduler.perception_worker:
                        assert (
                            not {"Mcp", "ConnectorList", "schedule_write", "schedule_edit"}
                            & tools.keys()
                        )
                        continue
                    assert {
                        "Mcp",
                        "ConnectorList",
                        "schedule_write",
                        "schedule_edit",
                    } <= tools.keys()
                    with pytest.raises(ValueError):
                        tools["schedule_write"].parameters.model_validate(
                            dict(
                                action="notify_device",
                                title="Test",
                                content="Hi",
                                targets=["phone"],
                                trigger_at="2026-12-21T09:00:00Z",
                            )
                        )
                    connectors.append(tools["ConnectorList"])

                # A new pairing and its later removal must reach already-bound tools.
                for name, room in (("phone", "room"), ("desktop", "other")):
                    http.devices.register(
                        HTTPDeviceBinding(
                            device_id=name,
                            user_id="local",
                            conversation_id=room,
                            device_type="mobile" if name == "phone" else "desktop",
                        )
                    )
                    http.device_capabilities.update(name, ["device_status"])

                perception = scheduler.perception_worker
                assert perception and perception.tool_factory
                combined = {t.name for t in perception.tool_factory("local", None)}
                assert {"schedule_read", "device_statuses"} <= combined
                assert not {"Mcp", "ConnectorList", "schedule_write", "schedule_edit"} & combined
                assert scheduler.notification_targets("local", "room") == {"phone"}
                notify = main["device_notify"]
                message = notify.parameters.model_validate(
                    dict(title="Sync", body="Complete", targets=["phone"])
                )
                sent = await notify.execute(message, ToolContext("first", 1, "run"))
                assert not sent.is_error, sent.content
                context = ToolContext("listing", 1)
                for tool in connectors:
                    result = await tool.execute(ConnectorListRequest(), context)
                    devices = json.loads(result.content)["devices"]
                    assert [d["device_id"] for d in devices] == ["phone"]
                    assert devices[0]["status"] == "online"
                    assert devices[0]["tools"] == ["device_status"]
                http.devices.archive("phone")
                assert not scheduler.notification_targets("local", "room")
                assert (await notify.execute(message, ToolContext("second", 1, "run"))).is_error
                for tool in connectors:
                    result = await tool.execute(ConnectorListRequest(), context)
                    assert json.loads(result.content)["devices"] == []
                assert not service._backgrounds

    asyncio.run(run())
