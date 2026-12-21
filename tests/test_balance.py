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
