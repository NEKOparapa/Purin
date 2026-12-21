"""Balance pauses are scoped to the actual model endpoint and credential."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from purin.agent import AgentRunner, AssistantMessage
from purin.agent.core.balance import BalanceAwareModel, BalancePausedError
from purin.config.api_keys import APIKeyRegistry
from purin.config.models import AppConfig, HTTPAdminSettings


@pytest.fixture
def registry(tmp_path, monkeypatch):
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "private"))
    cfg = AppConfig.model_validate(
        {
            "events": {
                "database_path": "db",
                "memory": {"user_dirs": {"u": "user"}},
                "perception_agent": {
                    "model": {"base_url": "https://other.invalid", "api_key": "test-fake-key"}
                },
            },
            "interfaces": {"http": {"enabled": True, "admin": {"enabled": True}}},
            "model": {"api_key": "test-fake-key"},
        }
    )
    return APIKeyRegistry(cfg, base_dir=tmp_path)


def test_balance_pause_is_bound_to_failing_key_not_replacement(registry):
    class Model:
        async def stream(self, context):
            registry.update("slot:support", "test-new-key")
            exc = RuntimeError("payment required")
            exc.status_code = 402
            raise exc
            yield AssistantMessage("unreachable")

    bad = BalanceAwareModel(lambda _: Model(), registry, "support")
    with pytest.raises(BalancePausedError):
        asyncio.run(AgentRunner(bad).run("test"))
    assert not bad.paused
    assert not registry.balance_paused("perception")
    assert registry.balance_paused("memory")
    main = BalanceAwareModel(
        lambda _: pytest.fail("blocked request reached provider"), registry, "main"
    )
    with pytest.raises(BalancePausedError):
        asyncio.run(AgentRunner(main).run("test"))


def test_rate_limit_is_not_a_balance_error(registry):
    class Model:
        async def stream(self, context):
            exc = RuntimeError("rate limit")
            exc.status_code = 429
            raise exc
            yield AssistantMessage("unreachable")

    model = BalanceAwareModel(lambda _: Model(), registry, "main")
    with pytest.raises(RuntimeError, match="rate limit"):
        asyncio.run(AgentRunner(model).run("test"))
    assert not model.paused


def test_admin_balance_resume(registry):
    pytest.importorskip("aiohttp")
    pytest.importorskip("segno")
    from aiohttp.test_utils import make_mocked_request
    from aiohttp.web import Application
    from multidict import MultiDict

    from purin.interfaces.admin.routes import AdminPanel
    from purin.interfaces.http_routes.common import HTTP_INTERFACE

    app = Application()
    auth = SimpleNamespace(session=lambda req: SimpleNamespace(csrf="demo"))
    panel = AdminPanel(HTTPAdminSettings(), {}, bucket_threshold=100, auth=auth)
    app[HTTP_INTERFACE] = SimpleNamespace(api_keys=registry)
    registry.pause_balance("support", "test-fake-key")

    async def run():
        response = await panel.keys(make_mocked_request("GET", "/admin/keys", app=app))
        assert "余额不足 · 已暂停" in response.text and "恢复调用" in response.text
        assert "test-fake-key" not in response.text
        post = make_mocked_request("POST", "/admin/keys", app=app)
        post.post = AsyncMock(
            return_value=MultiDict({"operation": "resume", "key_id": "slot:main"})
        )
        response = await panel.keys(post)
        assert response.status == 200 and "已恢复使用" in response.text
        assert "余额不足 · 已暂停" not in response.text
        assert not registry.balance_paused("support")

    asyncio.run(run())


def test_custom_memory_model_pauses_before_next_batch(tmp_path):
    from purin.config.models import MemorySettings
    from purin.events.runtime.memory_worker import MemoryWorker
    from purin.events.storage.sqlite import SQLiteStore
    from purin.memory import MemoryVault

    class Model:
        async def stream(self, context):
            exc = RuntimeError("insufficient balance")
            exc.status_code = 402
            raise exc
            yield AssistantMessage("unreachable")

    async def run(db):
        vault = MemoryVault(tmp_path / "memory")
        vault.initialize()
        worker = MemoryWorker(db, {"u": vault}, Model(), MemorySettings(), timezone=db.timezone)
        with pytest.raises(BalancePausedError):
            await worker._run(
                "u",
                "conversation",
                "batch",
                db.now_utc(),
                batch_key="test",
                room=None,
                owner_id=None,
            )
        assert worker.model.paused
        assert not await worker.process_user("u")

    with SQLiteStore(records_storage_path=tmp_path / "records") as db:
        asyncio.run(run(db))


def test_real_adapter_blocks_shared_requests_after_http_402(tmp_path, monkeypatch):
    from contextlib import asynccontextmanager

    openai = pytest.importorskip("openai")
    import httpx

    from purin.application import models

    calls = []

    async def handler(req):
        calls.append(req.url.path)
        return httpx.Response(402, json={"error": {"message": "Insufficient Balance"}})

    @asynccontextmanager
    async def client(settings):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as transport:
            async with openai.AsyncOpenAI(
                api_key="test",
                http_client=transport,
                base_url="https://test.invalid",
                max_retries=0,
            ) as api:
                yield api

    monkeypatch.setattr(models, "_client", client)
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "private"))
    cfg = AppConfig.model_validate(
        {
            "events": {"database_path": "db", "memory": {"user_dirs": {"u": "user"}}},
            "interfaces": {"http": {"enabled": True, "admin": {"enabled": True}}},
            "model": {"api_key": "shared-test-key"},
        }
    )

    async def run():
        async with models.open_models(cfg, base_dir=tmp_path) as opened:
            for model in (
                opened.support_model,
                opened.main,
                opened.memory_model,
                opened.perception_model,
            ):
                with pytest.raises(BalancePausedError):
                    await AgentRunner(model).run("test")
            assert len(calls) == 1
            opened.api_keys.resume_balance("slot:main")
            with pytest.raises(BalancePausedError):
                await AgentRunner(opened.main).run("test")
            assert len(calls) == 2 and opened.support_model.paused

    asyncio.run(run())
