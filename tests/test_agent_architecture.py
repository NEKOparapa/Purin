import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import aiohttp
import pytest

from purin.agent import AgentContext, AssistantMessage, ModelEvent
from purin.application.models import ModelSet
from purin.application.service import ConversationService
from purin.config.models import AppConfig
from purin.events.core import Device
from purin.events.storage.sqlite import SQLiteStore


class EchoModel:
    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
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
                "slices": {
                    "enabled": False,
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

                async with client.get(f"{base}/agents/snapshot", headers=headers) as response:
                    assert response.status == 200
                    assert response.headers["Cache-Control"] == "private, no-store"
                    data = await response.json()
                rows = {agent["id"]: agent for agent in data["agents"]}
                assert set(rows) == {"main", "subagent:reader", "memory", "perception"}
                assert rows["perception"]["enabled"] is with_vault
                assert rows["memory"]["enabled"] is with_vault
                if with_vault:
                    assert {"memory_read", "memory_write", "perception_read"} <= {
                        tool["name"] for tool in rows["memory"]["tools"]
                    }
                    assert "perception_read" in {
                        tool["name"] for tool in rows["perception"]["tools"]
                    }
                assert rows["main"]["system_prompt"] == "main base"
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
                assert {"device_messaging", "read", "quick_reply", "subagent_control"} <= (
                    descriptors.keys()
                )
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
                if with_vault:
                    assert main["system_prompt"].startswith("main base\n\n")
                else:
                    assert main["system_prompt"] == "main base"
                assert main["runtime"]["phase"] == "idle"
                assert main["runtime"]["events"][0]["type"] == "agent_end"
                assert "private chat" not in str(actual)
                assert {t["name"] for t in main["tools"]} == descriptors.keys()

    asyncio.run(run())
