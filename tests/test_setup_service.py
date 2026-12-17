import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from purin.agent import AssistantMessage
from purin.application import setup
from purin.application.setup import SetupError, SetupService
from purin.config.api_keys import APIKeyRegistry
from purin.config.bootstrap import initial_config, private_dir

_KEY = "sk-setup-secret-0000"
_MODEL = {
    "api": "responses",
    "model": "example",
    "api_key": _KEY,
    "base_url": "https://ai.example/v1",
}
_PREFS = {
    "nickname": "小苏",
    "character": "轻松自然",
    "timezone": "Asia/Tokyo",
    "memory": True,
    "perception": True,
    "share_key": True,
}


@pytest.fixture
def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SetupService:
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "private"))
    return SetupService(initial_config(), tmp_path / "config", AsyncMock())


def test_model_probe_uses_actual_stream_then_saves_separate_slots(
    service: SetupService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    requests = []

    async def respond(request: web.Request) -> web.Response:
        requests.append((request.headers.get("Authorization"), await request.json()))
        if len(requests) == 1:
            return web.json_response({"error": {"message": _KEY}}, status=401)
        message = {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "OK"}],
        }
        event = {
            "type": "response.completed",
            "response": {"status": "completed", "output": [message]},
        }
        chunk = json.dumps(event)
        return web.Response(
            text=f"data: {chunk}\n\ndata: [DONE]\n\n", content_type="text/event-stream"
        )

    async def run() -> None:
        provider = web.Application()
        provider.router.add_post("/v1/responses", respond)
        async with TestServer(provider) as server:
            url = str(server.make_url("/v1"))
            model = {**_MODEL, "base_url": url}
            with pytest.raises(SetupError, match="API Key") as denied:
                await service.test_model(**model)
            assert _KEY not in str(denied.value)
            ticket = await service.test_model(**model)
        assert len(requests) == 2
        auth, payload = requests[-1]
        assert auth == f"Bearer {_KEY}"
        assert payload == {
            "model": "example",
            "stream": True,
            "store": False,
            "include": ["reasoning.encrypted_content"],
            "input": [{"type": "message", "role": "user", "content": "请只回复 OK。"}],
        }
        assert not (tmp_path / "private").exists()
        assert not (tmp_path / "data").exists()
        await service.finish(ticket=ticket, **_PREFS)
        config = service.config
        assert config.setup and config.setup.completed
        assert config.model.api_key is None and config.model.api_key_env is None
        assert config.model.base_url == url
        assert config.events.perception.timezone == "Asia/Tokyo"
        assert _KEY not in config.model_dump_json()
        keys = APIKeyRegistry(config, base_dir=tmp_path / "config")
        assert config.events.support_active
        assert config.events.support_agent.mode == "proactive"
        assert config.events.perception.image.enabled
        slots = ("main", "perception", "memory", "support", "vision")
        assert all(keys.provider(slot)() == _KEY for slot in slots)
        root = tmp_path / "data/memory/local"
        assert "小苏" in (root / "about-user/profile.md").read_text("utf-8")
        assert "轻松自然" in (root / "agent-character/character.md").read_text("utf-8")
        with pytest.raises(SetupError, match="无需初始化"):
            await service.finish(ticket=ticket, **_PREFS)
        with pytest.raises(SetupError, match="无需初始化"):
            await service.test_model(**model)

    asyncio.run(run())


def test_invalid_or_stale_ticket_and_unsafe_inputs_never_commit(
    service: SetupService, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    probe = AsyncMock()
    monkeypatch.setattr(setup, "_probe", probe)
    monkeypatch.setattr(setup, "monotonic", lambda: 100)

    async def run() -> None:
        for change in (
            {"base_url": "https://name:password@example.com"},
            {"base_url": "http://example.org"},
            {"api": "something"},
            {"api_key": "bad key"},
            {"model": _KEY},
        ):
            with pytest.raises(SetupError) as error:
                await service.test_model(**{**_MODEL, **change})
            assert _KEY not in str(error.value)
        probe.assert_not_awaited()
        first = await service.test_model(**_MODEL)
        second = await service.test_model(**_MODEL)
        for ticket in ("", "凭据", first):
            with pytest.raises(SetupError) as invalid:
                await service.finish(ticket=ticket, **_PREFS)
            assert invalid.value.test_required
        for change in (
            {"share_key": False},
            {"memory": False},
            {"nickname": "name\nname"},
            {"timezone": "../invalid"},
            {"character": _KEY},
        ):
            with pytest.raises(SetupError) as rejected:
                await service.finish(ticket=second, **{**_PREFS, **change})
            if "character" in change:
                assert rejected.value.clear_inputs
            assert _KEY not in str(rejected.value)
        monkeypatch.setattr(setup, "monotonic", lambda: 1000)
        with pytest.raises(SetupError, match="过期"):
            await service.finish(ticket=second, **_PREFS)

    asyncio.run(run())
    assert not list(tmp_path.iterdir())


def test_probe_timeout_closes_client_and_invalidates_past_test(
    service: SetupService, monkeypatch: pytest.MonkeyPatch
) -> None:
    class SlowModel:
        async def stream(self, context):
            await asyncio.sleep(1)
            yield AssistantMessage("OK")

    closed = False

    @asynccontextmanager
    async def open_slow(*args, **kwargs):
        nonlocal closed
        try:
            yield SlowModel()
        finally:
            closed = True

    async def run() -> None:
        with monkeypatch.context() as patch:
            patch.setattr(setup, "_probe", AsyncMock())
            token = await service.test_model(**_MODEL)
        monkeypatch.setattr(setup, "open_model", open_slow)
        monkeypatch.setattr(setup, "_TEST_TIMEOUT", 0.01)
        with pytest.raises(SetupError, match="超时"):
            await service.test_model(**_MODEL)
        assert closed
        with pytest.raises(SetupError, match="验证"):
            await service.finish(ticket=token, **_PREFS)

    asyncio.run(run())


def test_retry_activation_preserves_template_and_clears_unused_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "private"))
    monkeypatch.setattr(setup, "_probe", AsyncMock())
    activate = AsyncMock(side_effect=[RuntimeError(_KEY), RuntimeError(_KEY), None])
    service = SetupService(initial_config(), tmp_path / "config", activate)

    async def run() -> None:
        ticket = await service.test_model(**_MODEL)
        for _ in range(2):
            with pytest.raises(SetupError, match="启动失败") as error:
                await service.finish(ticket=ticket, **_PREFS)
            assert _KEY not in str(error.value)
            assert not service.config.setup.completed
        role = tmp_path / "data/memory/local/agent-character/character.md"
        assert role.read_text("utf-8").count("轻松自然") == 1
        assert "协作约定" in role.read_text("utf-8")
        model = {**_MODEL, "base_url": "https://other.example", "api_key": "new-credential"}
        new_ticket = await service.test_model(**model)
        await service.finish(
            ticket=new_ticket,
            nickname="Su",
            character="简洁",
            timezone="UTC",
            share_key=False,
            memory=False,
            perception=False,
        )
        config = service.config
        assert config.setup.completed
        assert not config.events.memory.enabled and not config.events.perception_agent.enabled
        assert "轻松自然" not in role.read_text("utf-8")
        assert "简洁" in config.agent.system_prompt and "Su" in config.agent.system_prompt
        path = private_dir(config, tmp_path / "config") / "api-keys.json"
        assert json.loads(path.read_text("utf-8")) == {"slot:main": "new-credential"}

    asyncio.run(run())


def test_concurrent_finish_cannot_restart_after_client_disconnect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "private"))
    monkeypatch.setattr(setup, "_probe", AsyncMock())

    async def run() -> None:
        started, resume = asyncio.Event(), asyncio.Event()

        async def activate(config):
            started.set()
            await resume.wait()

        callback = AsyncMock(side_effect=activate)
        service = SetupService(initial_config(), tmp_path / "config", callback)
        ticket = await service.test_model(**_MODEL)
        first = asyncio.create_task(service.finish(ticket=ticket, **_PREFS))
        await asyncio.wait_for(started.wait(), 5)
        first.cancel()
        second = asyncio.create_task(service.finish(ticket=ticket, **_PREFS))
        await asyncio.sleep(0)
        assert not first.done() and not second.done()
        resume.set()
        with pytest.raises(asyncio.CancelledError):
            await first
        with pytest.raises(SetupError, match="无需初始化"):
            await second
        callback.assert_awaited_once()

    asyncio.run(run())
