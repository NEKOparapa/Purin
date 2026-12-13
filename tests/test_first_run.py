"""从空目录到首次交流，真实走 HTTP、模型流、SQLite 和服务重启。"""

import asyncio
import json
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from unittest.mock import patch

import pytest
from aiohttp import ClientConnectionError, ClientSession, web
from aiohttp.test_utils import TestServer, unused_port

from purin.agent import AgentContext, UserMessage
from purin.agent.core.completion import complete_text
from purin.application.install import initialize
from purin.application.models import open_models
from purin.application.server import run_server
from purin.config import ConfigError, ConfigManager
from purin.config.api_keys import APIKeyRegistry
from purin.config.bootstrap import initial_config

_PASSWORD = "test-admin-password-123"
_KEY = "sk-test-install-key-123"
_DEVICE_ID = "desktop-" + "a" * 24
_INSTANCE = "desktop-instance-0"
_TOKEN = "b" * 43


@asynccontextmanager
async def _server(manager: ConfigManager) -> AsyncIterator[ClientSession]:
    task = asyncio.create_task(run_server(manager))
    port = manager.config.interfaces.http.port
    try:
        async with ClientSession(
            base_url=f"http://127.0.0.1:{port}",
            headers={"X-Forwarded-Proto": "https", "Origin": f"https://127.0.0.1:{port}"},
        ) as client:
            async with asyncio.timeout(10):
                while not task.done():
                    try:
                        async with client.get("/health") as response:
                            assert response.status == 200
                            break
                    except ClientConnectionError:
                        await asyncio.sleep(0.025)
                else:
                    await task
                    pytest.fail("Server stopped during startup")
            yield client
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


async def _login(client: ClientSession, landing: str) -> str:
    async with client.post(
        "/admin/login", data={"password": _PASSWORD}, allow_redirects=False,
    ) as response:
        assert response.status == 303 and response.headers["Location"] == landing
        cookie = response.cookies["__Host-purin-admin"]
        assert cookie["secure"]
        client.headers["Cookie"] = f"{cookie.key}={cookie.value}"
    async with client.get(landing) as response:
        assert response.status == 200
        return re.findall('name="csrf" value="([^"]+)"', await response.text())[0]


async def _pair(client: ClientSession, csrf: str) -> None:
    async with client.get("/admin/devices?welcome=1") as response:
        page = await response.text()
        assert "添加第一台设备" in page and "Purin 已就绪" in page
        assert "/admin/setup/test" not in page
    async with client.get("/admin/devices?section=wait") as response:
        assert response.status == 204
    async with client.post(
        "/admin/devices", data={"csrf": csrf, "operation": "pair"}
    ) as response:
        page = await response.text()
        assert 'value="https://purin.example.com/#purin-pair=' in page
        code = re.findall(r"#purin-pair=([0-9-]+)", page)[0]
    async with client.post(
        "/v1/devices/pair",
        headers={"X-Device-ID": _DEVICE_ID, "X-Device-Platform": "windows"},
        json={
            "code": code, "token": _TOKEN, "device_type": "desktop",
            "installation": _INSTANCE, "device_name": "Desk",
        },
    ) as response:
        assert await response.json() == {"device_id": _DEVICE_ID}
    async with client.get("/admin/devices?section=wait") as response:
        assert "Desk" in await response.text()
    async with client.get(
        "/admin/devices?section=wait", headers={"HX-Request": "true"}
    ) as response:
        assert response.headers["HX-Redirect"] == "/admin/devices"


async def _chat(client: ClientSession) -> None:
    headers = {
        "X-Device-ID": _DEVICE_ID, "X-Device-Instance": _INSTANCE,
        "Authorization": "Bearer " + _TOKEN,
    }
    async with client.post(
        "/v1/messages", headers=headers, json={"message_id": "first", "text": "你好"}
    ) as response:
        assert response.status == 202
        job = (await response.json())["job_id"]
    async with asyncio.timeout(10):
        while True:
            async with client.get(f"/v1/jobs/{job}", headers=headers) as response:
                result = await response.json()
            if result["status"] in {"failed", "completed"}:
                assert result["status"] == "completed"
                assert "Purin is ready" in str(result["outputs"])
                return
            await asyncio.sleep(0.05)


def test_new_instance_activation_retry_pair_chat_and_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PURIN_ADMIN_PASSWORD", _PASSWORD)
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "secrets"))
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    manager = ConfigManager(tmp_path / "config/settings.json")
    initialize(manager, port=unused_port(), public_url="purin.example.com", timezone="UTC")
    db = tmp_path / "data/events.sqlite3"
    requests = []

    async def model(request: web.Request) -> web.Response:
        assert request.headers["Authorization"] == "Bearer " + _KEY
        body = await request.json()
        requests.append(body)
        text = "Purin is ready" if "tools" in body else "OK"
        choice = {"index": 0, "delta": {"content": text}, "finish_reason": "stop"}
        event = json.dumps({"choices": [choice]})
        return web.Response(
            text=f"data: {event}\n\ndata: [DONE]\n\n", content_type="text/event-stream"
        )

    async def run() -> None:
        app = web.Application()
        app.router.add_post("/v1/chat/completions", model)
        async with TestServer(app) as upstream, _server(manager) as client:
            async with client.get("/health") as response:
                assert await response.json() == {"status": "setup_required"}
            assert not db.exists()
            csrf = await _login(client, "/admin/setup")
            async with client.post("/v1/messages") as response:
                assert response.status == 404
            async with client.post(
                "/admin/setup/test",
                data={
                    "csrf": csrf, "api": "chat_completions", "model": "test-model",
                    "base_url": str(upstream.make_url("/v1")), "api_key": _KEY,
                },
            ) as response:
                page = await response.text()
                assert response.status == 200 and _KEY not in page
                ticket = re.findall('name="ticket" value="([^"]+)"', page)[0]
            assert not db.exists() and len(requests) == 1
            form = {"csrf": csrf, "ticket": ticket, "timezone": "Asia/Shanghai", "nickname": "Su"}
            with patch.object(manager, "save", side_effect=ConfigError("private cause")):
                async with client.post("/admin/setup/finish", data=form) as response:
                    assert response.status == 400 and "private cause" not in await response.text()
                assert not manager.load().setup.completed
                async with client.get("/health") as response:
                    assert await response.json() == {"status": "setup_required"}
            async with client.post(
                "/admin/setup/finish", data=form, allow_redirects=False
            ) as response:
                assert response.status == 303
                assert response.headers["Location"] == "/admin/devices?welcome=1"
            assert db.exists() and manager.load().setup.completed
            async with client.post("/admin/setup/finish", data=form) as response:
                assert response.status == 404
            async with client.get("/admin/health") as response:
                assert (await response.json())["scheduler"] == "running"
            await _pair(client, csrf)
            await _chat(client)
            assert len(requests) == 2
        async with _server(manager) as restarted:
            await _login(restarted, "/admin/devices")
            async with restarted.get("/admin/setup") as response:
                assert response.status == 404
            async with restarted.get("/admin/devices") as response:
                assert "Desk" in await response.text()

    asyncio.run(run())
    for path in (manager.path, tmp_path / "logs/purin.log"):
        text = path.read_text(encoding="utf-8")
        assert _KEY not in text and _PASSWORD not in text


def test_inherited_models_share_transport_but_resolve_per_request_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import openai

    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "private"))
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    received: dict[str, str] = {}

    async def reply(request: web.Request) -> web.Response:
        role = (await request.json())["messages"][0]["content"]
        received[role] = request.headers["Authorization"]
        choice = {"index": 0, "delta": {"content": "OK"}, "finish_reason": "stop"}
        event = json.dumps({"choices": [choice]})
        return web.Response(
            text=f"data: {event}\n\ndata: [DONE]\n\n", content_type="text/event-stream"
        )

    async def run() -> None:
        provider = web.Application()
        provider.router.add_post("/v1/chat/completions", reply)
        async with TestServer(provider) as upstream:
            manager = ConfigManager(tmp_path / "config/settings.json")
            manager.save(initial_config())
            config = manager.update({
                "setup": {"completed": True},
                "model": {"api": "chat_completions", "base_url": str(upstream.make_url("/v1"))},
            })
            keys = APIKeyRegistry(config, base_dir=manager.base_dir)
            keys.update_many({f"slot:{r}": f"key-{r}" for r in ("main", "memory", "perception")})
            with patch("openai.AsyncOpenAI", wraps=openai.AsyncOpenAI) as client:
                async with open_models(config, base_dir=manager.base_dir) as models:
                    assert client.call_count == 1
                    assert models.api_keys and models.memory_model and models.perception_model
                    models.api_keys.update("slot:memory", "updated")
                    roles = {
                        "main": models.main, "memory": models.memory_model,
                        "perception": models.perception_model,
                    }
                    await asyncio.gather(*(
                        complete_text(model, AgentContext("", (UserMessage(role),), ()), 5)
                        for role, model in roles.items()
                    ))
        assert received == {
            "main": "Bearer key-main", "perception": "Bearer key-perception",
            "memory": "Bearer updated",
        }

    asyncio.run(run())
