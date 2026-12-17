import asyncio
import json
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer
from bs4 import BeautifulSoup

from purin.config.api_keys import APIKeyRegistry, subagent_slot
from purin.config.models import (
    AppConfig,
    AudioPerceptionSettings,
    ConfigError,
    EventSettings,
    HTTPAdminSettings,
    HTTPSettings,
    ImageModelSettings,
    ImagePerceptionSettings,
    InterfacesSettings,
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
        "支援 Agent",
        "子 Agent · researcher",
        "截图识别",
        "语音转录",
    ]
    key_ids = [u.key_id for u in usages]
    assert len(key_ids) == len(set(key_ids))

    # Even though main, perception, memory, and subagent share ARK_API_KEY by default,
    # overriding perception only changes perception and leaves others on ARK_API_KEY.
    registry.update("slot:perception", "sk-perception-only-1111")
    registry.update("slot:asr", "sk-asr-only-3333")

    assert registry.provider("main")() == "sk-env-ark-0000"
    assert registry.provider("perception")() == "sk-perception-only-1111"
    assert registry.provider("memory")() == "sk-env-ark-0000"
    assert registry.provider("support")() == "sk-env-ark-0000"
    assert registry.provider(subagent_slot("researcher"))() == "sk-env-ark-0000"
    assert registry.provider("asr")() == "sk-asr-only-3333"
    with pytest.raises(ConfigError):
        registry.provider("vision")()

    _, updated_details = registry.admin_overview()
    assert updated_details["slot:perception"].overridden is True
    assert updated_details["slot:perception"].source == "独立密钥"
    assert updated_details["slot:perception"].has_fallback is True
    assert updated_details["slot:main"].overridden is False
    assert updated_details["slot:main"].source == "环境变量"
    assert updated_details["slot:vision"].configured is False
    assert updated_details["slot:vision"].source == "待设置"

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
                "slot:web": "obsolete",
                "slot:web_search": "obsolete",
                "slot:web_fetch": "obsolete",
            }
        ),
        encoding="utf-8",
    )

    registry = APIKeyRegistry(cfg, base_dir=tmp_path)
    assert registry.provider("main")() == "sk-legacy-ark-8888"
    assert registry.provider("memory")() == "sk-legacy-ark-8888"
    assert registry.provider("asr")() == "sk-legacy-ds-9999"

    registry.update("slot:asr", "sk-new-asr-7777")
    assert all(not key.startswith("slot:web") for key in json.loads(probe._path.read_text()))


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
            assert len(items) == 7
            titles = [item.select_one("h3").get_text(strip=True) for item in items]
            assert titles == [
                "主 Agent",
                "感知 Agent",
                "记忆 Agent",
                "支援 Agent",
                "子 Agent · researcher",
                "截图识别",
                "语音转录",
            ]
            csrf = soup.select_one('input[name="csrf"]')["value"]

            # Override only the vision key.
            async with client.post(
                "/admin/keys",
                headers={**headers, "Origin": origin, "HX-Request": "true"},
                data={
                    "csrf": csrf,
                    "key_id": "slot:vision",
                    "operation": "update",
                    "api_key": "sk-independent-vision-5678",
                },
            ) as update_resp:
                assert update_resp.status == 200
                updated = BeautifulSoup(await update_resp.text(), "html.parser")

            vision_card = updated.select_one("#setting-slot-vision")
            asr_card = updated.select_one("#setting-slot-asr")
            assert "已配置" in vision_card.get_text()
            assert "••••5678" in vision_card.get_text()
            assert "独立密钥" in vision_card.get_text()
            assert "待配置" in asr_card.get_text()

            # Invalid API key with whitespace returns 400 on that item only.
            async with client.post(
                "/admin/keys",
                headers={**headers, "Origin": origin, "HX-Request": "true"},
                data={
                    "csrf": csrf,
                    "key_id": "slot:asr",
                    "operation": "update",
                    "api_key": "bad key",
                },
            ) as bad_resp:
                assert bad_resp.status == 400
                bad_html = BeautifulSoup(await bad_resp.text(), "html.parser")
                assert "密钥格式无效" in bad_html.select_one("#setting-slot-asr").get_text()

            # Clear the override.
            async with client.post(
                "/admin/keys",
                headers={**headers, "Origin": origin, "HX-Request": "true"},
                data={
                    "csrf": csrf,
                    "key_id": "slot:vision",
                    "operation": "clear",
                },
            ) as clear_resp:
                assert clear_resp.status == 200
                cleared = BeautifulSoup(await clear_resp.text(), "html.parser")
                assert "待配置" in cleared.select_one("#setting-slot-vision").get_text()

    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        asyncio.run(check(store))


def test_vision_slot_is_always_configurable_with_http_and_inherits_main_model(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from purin.config.bootstrap import initial_config

    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "settings"))
    cfg = initial_config()
    assert not cfg.events.perception.image.enabled
    assert cfg.events.perception.image.model is None

    registry = APIKeyRegistry(cfg, base_dir=tmp_path)
    usages, details = registry.admin_overview()
    vision = next(u for u in usages if u.key_id == "slot:vision")
    assert vision.name == "截图识别"
    assert vision.group == "语音与图像"
    assert vision.inherits_main is True
    assert vision.model == cfg.model.model
    assert not details["slot:vision"].configured
    assert not registry.has_override("vision")

    registry.update("slot:vision", "sk-deepseek-vision-key")
    assert registry.has_override("vision")
    assert registry.provider("vision")() == "sk-deepseek-vision-key"

    enabled_inherit = ImagePerceptionSettings(enabled=True, model=None)
    assert enabled_inherit.enabled and enabled_inherit.model is None
