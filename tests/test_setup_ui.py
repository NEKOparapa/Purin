import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from aiohttp import ClientResponse
from aiohttp.test_utils import TestClient, TestServer
from bs4 import BeautifulSoup

from purin.application.setup import SetupService
from purin.config.bootstrap import initial_config
from purin.interfaces.admin.auth import AdminAuth
from purin.interfaces.admin.setup import create_setup_app


@pytest.mark.parametrize("skip", [False, True])
def test_setup_pages_require_login_verified_model_and_explicit_preferences(
    tmp_path: Path, skip: bool
) -> None:
    password = "test-setup-admin-password"
    secret = "sk-sensitive-setup-key"
    config = initial_config(timezone="Asia/Tokyo")
    auth = AdminAuth(config.interfaces.http.admin, {"PURIN_ADMIN_PASSWORD": password})
    service = SetupService(config, tmp_path, AsyncMock())

    async def run() -> None:
        app = create_setup_app(service, auth)
        async with TestClient(TestServer(app)) as client:
            assert await (await client.get("/health")).json() == {"status": "setup_required"}
            assert (await client.post("/v1/devices/pair")).status == 404
            assert (await client.get("/admin/setup")).status == 403
            headers = {"X-Forwarded-Proto": "https", "Origin": f"https://{client.host}:{client.port}"}
            page = await client.get("/admin/setup", headers=headers, allow_redirects=False)
            assert page.status == 303 and page.headers["Location"] == "/admin/login"
            login_page = await (await client.get("/admin/login", headers=headers)).text()
            assert "首次设置" in login_page and "部署时设置的管理员口令" in login_page
            login = await client.post(
                "/admin/login", headers=headers, data={"password": password}, allow_redirects=False,
            )
            assert login.status == 303 and login.headers["Location"] == "/admin/setup"
            cookie = login.cookies["__Host-purin-admin"]
            assert cookie["secure"] and cookie["httponly"]
            headers["Cookie"] = f"__Host-purin-admin={cookie.value}"
            assert (await client.get("/admin/devices", headers=headers)).status == 404
            page = await client.get("/admin", headers=headers)
            assert page.status == 200 and page.headers["Cache-Control"] == "private, no-store"
            html = await page.text()
            assert all(name in html for name in ("火山方舟", "DeepSeek", "OpenAI", "自定义"))
            assert password not in html
            doc = BeautifulSoup(html, "html.parser")
            csrf = doc.select_one("#setup-flow input[name=csrf]")["value"]

            async def submit(step: str, **fields: str) -> ClientResponse:
                return await client.post(
                    "/admin/setup/" + step, headers=headers, allow_redirects=False,
                    data={"csrf": csrf, **fields},
                )

            assert (await submit("test", csrf="invalid")).status == 403
            assert (await submit("finish", skip="1")).status == 400
            model = dict(api="chat_completions", base_url="https://example.com/v1", api_key=secret)
            invalid = await submit("test", **model, model=secret)
            assert invalid.status == 400 and secret not in await invalid.text()
            if skip:
                headers["HX-Request"] = "true"
            with patch("purin.application.setup._probe") as probe:
                response = await submit("test", **model, model="demo")
                probe.assert_awaited_once()
            html = await response.text()
            assert response.status == 200 and secret not in html
            assert ("<!doctype" in html) is not skip
            doc = BeautifulSoup(html, "html.parser")
            assert doc.select_one("option[selected]")["value"] == "Asia/Tokyo"
            defaults = {"share_key", "memory", "support", "proactive"}
            assert {el["name"] for el in doc.select("input[type=checkbox][checked]")} == defaults
            ticket = doc.select_one("input[name=ticket]")["value"]
            refreshed = await (await client.get("/admin/setup", headers=headers)).text()
            assert ticket in refreshed and "demo" in refreshed and secret not in refreshed
            assert "15 分钟" in refreshed
            back = await client.get("/admin/setup?step=model", headers=headers)
            assert ticket not in await back.text()
            if not skip:
                other = {k: v for k, v in headers.items() if k != "Cookie"}
                second = await client.post(
                    "/admin/login", data={"password": password}, headers=other,
                    allow_redirects=False,
                )
                other["Cookie"] = "__Host-purin-admin=" + second.cookies["__Host-purin-admin"].value
                other_form = await (await client.get("/admin/setup", headers=other)).text()
                assert ticket not in other_form and "连接主模型" in other_form
                other_doc = BeautifulSoup(other_form, "html.parser")
                other_csrf = other_doc.select_one("input[name=csrf]")["value"]
                rejected = await client.post(
                    "/admin/setup/finish", headers=other,
                    data={"csrf": other_csrf, "ticket": ticket, "skip": "1"},
                )
                assert rejected.status == 400 and ticket not in await rejected.text()
            expired = await submit("finish", ticket="unknown")
            assert expired.status == 400 and "连接主模型" in await expired.text()
            invalid = await submit("finish", ticket=ticket, character=secret)
            assert invalid.status == 400 and secret not in await invalid.text()
            missing = await submit("finish", ticket=ticket, memory="1")
            assert missing.status == 400 and ticket in await missing.text()

            with patch.object(service, "_commit") as commit:
                result = await submit(
                    "finish", ticket=ticket, nickname="小雨", character="好" * 2000,
                    timezone="Asia/Shanghai", memory="1", perception="1", share_key="1",
                    support="1", proactive="1", skip="1" if skip else "0",
                )
                assert result.status == (200 if skip else 303)
                assert result.headers["HX-Redirect" if skip else "Location"] == (
                    "/admin/devices?welcome=1"
                )
                assert result.headers["Connection"] == "close"
                commit.assert_awaited_once()
                final, _, nickname, character = commit.await_args.args
                assert final.events.memory.enabled is not skip
                assert final.events.perception_agent.enabled is not skip
                assert final.events.support_active is not skip
                assert not final.events.support_agent.allow_perception
                zone = "Asia/Tokyo" if skip else "Asia/Shanghai"
                assert final.events.perception.timezone == zone
                assert nickname == ("" if skip else "小雨")
                assert character == ("" if skip else "好" * 2000)

    asyncio.run(run())
