import asyncio
import json
from pathlib import Path

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from bs4 import BeautifulSoup

from purin.agent import ToolContext
from purin.agent.tools.web import WebFetchInput, WebSearchInput, open_web_tools
from purin.config.api_keys import APIKeyRegistry, subagent_slot
from purin.config.models import (
    AppConfig,
    AudioPerceptionSettings,
    ConfigError,
    DeepSeekWebSettings,
    EventSettings,
    HTTPAdminSettings,
    HTTPSettings,
    ImageModelSettings,
    ImagePerceptionSettings,
    InterfacesSettings,
    MainToolsSettings,
    MemorySettings,
    PerceptionAgentSettings,
    PerceptionSettings,
    SubagentSettings,
)
from purin.events.ingress.gateway import EventGateway
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface


def _sample_config(tmp_path: Path) -> AppConfig:
    return AppConfig(
        tools=MainToolsSettings(web=DeepSeekWebSettings(enabled=True)),
        subagents=[SubagentSettings(name="researcher")],
        events=EventSettings(
            database_path=str(tmp_path / "events.sqlite3"),
            memory=MemorySettings(
                enabled=True,
                user_dirs={"local": str(tmp_path / "memory")},
                records_storage_path=str(tmp_path / "records"),
            ),
            perception_agent=PerceptionAgentSettings(enabled=True),
            perception=PerceptionSettings(
                audio=AudioPerceptionSettings(
                    enabled=True, storage_path=str(tmp_path / "audio")
                ),
                image=ImagePerceptionSettings(
                    enabled=True,
                    storage_path=str(tmp_path / "screenshots"),
                    model=ImageModelSettings(),
                ),
            ),
        ),
        interfaces=InterfacesSettings(
            http=HTTPSettings(enabled=True, admin=HTTPAdminSettings(enabled=True))
        ),
    )


def test_each_setting_has_independent_api_key_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "settings"))
    monkeypatch.setenv("ARK_API_KEY", "sk-env-ark-0000")
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    monkeypatch.delenv("VISION_API_KEY", raising=False)

    cfg = _sample_config(tmp_path)
    registry = APIKeyRegistry(cfg, base_dir=tmp_path)
    usages, details = registry.admin_overview()

    names = [u.name for u in usages]
    assert names == [
        "主 Agent",
        "感知 Agent",
        "记忆 Agent",
        "子 Agent · researcher",
        "截图识别",
        "语音转录",
        "网络搜索",
        "网页读取",
    ]
    key_ids = [u.key_id for u in usages]
    assert len(key_ids) == len(set(key_ids))

    # Even though main, perception, memory, and subagent share ARK_API_KEY by default,
    # overriding perception only changes perception and leaves others on ARK_API_KEY.
    registry.update("slot:perception", "sk-perception-only-1111")
    registry.update("slot:web_search", "sk-search-only-2222")
    registry.update("slot:asr", "sk-asr-only-3333")

    assert registry.provider("main")() == "sk-env-ark-0000"
    assert registry.provider("perception")() == "sk-perception-only-1111"
    assert registry.provider("memory")() == "sk-env-ark-0000"
    assert registry.provider(subagent_slot("researcher"))() == "sk-env-ark-0000"
    assert registry.provider("web_search")() == "sk-search-only-2222"
    assert registry.provider("asr")() == "sk-asr-only-3333"
    with pytest.raises(ConfigError):
        registry.provider("web_fetch")()

    _, updated_details = registry.admin_overview()
    assert updated_details["slot:perception"].overridden is True
    assert updated_details["slot:perception"].source == "独立密钥"
    assert updated_details["slot:perception"].has_fallback is True
    assert updated_details["slot:main"].overridden is False
    assert updated_details["slot:main"].source == "环境变量"
    assert updated_details["slot:web_fetch"].configured is False
    assert updated_details["slot:web_fetch"].source == "待设置"

    # Restarting preserves per-slot isolation (setting main does not leak to memory).
    monkeypatch.delenv("ARK_API_KEY", raising=False)
    registry.update("slot:main", "sk-main-only-4444")
    reloaded = APIKeyRegistry(cfg, base_dir=tmp_path)
    assert reloaded.provider("main")() == "sk-main-only-4444"
    assert reloaded.provider("perception")() == "sk-perception-only-1111"
    with pytest.raises(ConfigError):
        reloaded.provider("memory")()

    # Clearing an independent key removes only that slot.
    reloaded.clear("slot:perception")
    with pytest.raises(ConfigError):
        reloaded.provider("perception")()
    assert reloaded.provider("main")() == "sk-main-only-4444"


def test_legacy_saved_keys_migrate_cleanly_to_independent_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings_dir = tmp_path / "settings"
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(settings_dir))
    monkeypatch.delenv("ARK_API_KEY", raising=False)
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)

    cfg = _sample_config(tmp_path)
    probe = APIKeyRegistry(cfg, base_dir=tmp_path)
    assert probe._path is not None
    probe._path.parent.mkdir(parents=True, exist_ok=True)
    probe._path.write_text(
        json.dumps(
            {
                "env:ARK_API_KEY": "sk-legacy-ark-8888",
                "env:DEEPSEEK_API_KEY": "sk-legacy-ds-9999",
            }
        ),
        encoding="utf-8",
    )

    registry = APIKeyRegistry(cfg, base_dir=tmp_path)
    assert registry.provider("main")() == "sk-legacy-ark-8888"
    assert registry.provider("memory")() == "sk-legacy-ark-8888"
    assert registry.provider("web_search")() == "sk-legacy-ds-9999"
    assert registry.provider("web_fetch")() == "sk-legacy-ds-9999"
    assert registry.provider("asr")() == "sk-legacy-ds-9999"

    registry.update("slot:web_fetch", "sk-new-fetch-7777")
    assert registry.provider("web_search")() == "sk-legacy-ds-9999"
    assert registry.provider("web_fetch")() == "sk-new-fetch-7777"
    assert registry.provider("asr")() == "sk-legacy-ds-9999"


def test_web_tools_use_separate_search_and_fetch_keys() -> None:
    seen: dict[str, str] = {}

    async def run() -> None:
        app = web.Application()

        async def handle_search(request: web.Request) -> web.Response:
            seen["search"] = request.headers.get("Authorization", "")
            return web.json_response(
                {"results": [{"title": "Doc", "url": "https://example.com", "summary": "ok"}]}
            )

        async def handle_fetch(request: web.Request) -> web.Response:
            seen["fetch"] = request.headers.get("Authorization", "")
            return web.json_response({"title": "Doc", "content": "Hello"})

        app.router.add_post("/v1/tools/search", handle_search)
        app.router.add_post("/v1/tools/fetch", handle_fetch)

        async with TestServer(app) as server:
            settings = DeepSeekWebSettings(
                enabled=True, base_url=f"http://127.0.0.1:{server.port}/v1"
            )
            async with open_web_tools(
                settings,
                lambda: "sk-search-token",
                fetch_api_key=lambda: "sk-fetch-token",
            ) as (search_tool, fetch_tool):
                ctx = ToolContext(call_id="c1", turn=1)
                r1 = await search_tool.execute(WebSearchInput(query="purin"), ctx)
                r2 = await fetch_tool.execute(WebFetchInput(url="https://example.com"), ctx)
                assert not r1.is_error
                assert not r2.is_error

    asyncio.run(run())
    assert seen == {
        "search": "Bearer sk-search-token",
        "fetch": "Bearer sk-fetch-token",
    }


def test_admin_keys_page_separates_settings_and_updates_independently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "settings"))
    monkeypatch.delenv("ARK_API_KEY", raising=False)
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    monkeypatch.delenv("VISION_API_KEY", raising=False)

    cfg = _sample_config(tmp_path)
    registry = APIKeyRegistry(cfg, base_dir=tmp_path)

    async def check(store: SQLiteStore) -> None:
        password = "admin-keys-page-password"
        interface = HTTPInterface(
            cfg.interfaces.http,
            EventGateway(store),
            api_keys=registry,
            environ={"PURIN_ADMIN_PASSWORD": password},
            base_dir=tmp_path,
        )
        async with TestClient(TestServer(interface.create_app())) as client:
            headers = {"X-Forwarded-Proto": "https"}
            origin = str(client.make_url("/").origin().with_scheme("https"))
            async with client.post(
                "/admin/login",
                headers={**headers, "Origin": origin},
                data={"password": password},
                allow_redirects=False,
            ) as login:
                assert login.status == 303
                cookie = login.cookies["__Host-purin-admin"].value
                headers["Cookie"] = "__Host-purin-admin=" + cookie

            async with client.get("/admin/keys", headers=headers) as resp:
                assert resp.status == 200
                soup = BeautifulSoup(await resp.text(), "html.parser")

            items = soup.select(".credential-item")
            assert len(items) == 8
            titles = [item.select_one("h3").get_text(strip=True) for item in items]
            assert titles == [
                "主 Agent",
                "感知 Agent",
                "记忆 Agent",
                "子 Agent · researcher",
                "截图识别",
                "语音转录",
                "网络搜索",
                "网页读取",
            ]
            csrf = soup.select_one('input[name="csrf"]')["value"]

            # Update only 网络搜索; 网页读取 and 语音转录 remain待配置.
            async with client.post(
                "/admin/keys",
                headers={**headers, "Origin": origin, "HX-Request": "true"},
                data={
                    "csrf": csrf,
                    "key_id": "slot:web_search",
                    "operation": "update",
                    "api_key": "sk-independent-search-5678",
                },
            ) as update_resp:
                assert update_resp.status == 200
                updated = BeautifulSoup(await update_resp.text(), "html.parser")

            search_card = updated.select_one("#setting-slot-web_search")
            fetch_card = updated.select_one("#setting-slot-web_fetch")
            asr_card = updated.select_one("#setting-slot-asr")
            assert "已配置" in search_card.get_text()
            assert "••••5678" in search_card.get_text()
            assert "独立密钥" in search_card.get_text()
            assert "待配置" in fetch_card.get_text()
            assert "待配置" in asr_card.get_text()

            # Invalid API key with whitespace returns 400 on that item only.
            async with client.post(
                "/admin/keys",
                headers={**headers, "Origin": origin, "HX-Request": "true"},
                data={
                    "csrf": csrf,
                    "key_id": "slot:web_fetch",
                    "operation": "update",
                    "api_key": "bad key",
                },
            ) as bad_resp:
                assert bad_resp.status == 400
                bad_html = BeautifulSoup(await bad_resp.text(), "html.parser")
                assert "密钥格式无效" in bad_html.select_one("#setting-slot-web_fetch").get_text()

            # Clear 网络搜索 independent key.
            async with client.post(
                "/admin/keys",
                headers={**headers, "Origin": origin, "HX-Request": "true"},
                data={
                    "csrf": csrf,
                    "key_id": "slot:web_search",
                    "operation": "clear",
                },
            ) as clear_resp:
                assert clear_resp.status == 200
                cleared = BeautifulSoup(await clear_resp.text(), "html.parser")
                assert "待配置" in cleared.select_one("#setting-slot-web_search").get_text()

    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        asyncio.run(check(store))
