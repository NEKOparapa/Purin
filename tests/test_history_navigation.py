import asyncio
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from aiohttp.test_utils import TestClient, TestServer
from bs4 import BeautifulSoup

from purin.config.models import HTTPAdminSettings, HTTPSettings
from purin.events.ingress.gateway import EventGateway
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface


def test_history_navigation(tmp_path: Path) -> None:
    navigation = [
        ("设备绑定", "/admin/devices"), ("模型密钥", "/admin/keys"),
        ("事件记录", "/admin/events"), ("调度中心", "/admin/dispatch"),
        ("Agent 架构", "/admin/agents"),
        ("Agent运行", "/admin/agent-runs"), ("Agent记忆", "/admin/memory"),
        ("其他设置", "/admin/settings"),
    ]
    sections = {
        "/admin/agent-runs": ("Agent运行", {
            "chat": "主 Agent", "perceptionagent": "感知 Agent", "memoryagent": "记忆 Agent",
        }),
        "/admin/events": ("事件记录", {
            "conversation": "交流层", "notification": "通知层", "perception": "感知层",
            "record": "记录层",
        }),
    }

    async def check(store: SQLiteStore) -> None:
        password = "local-navigation-test"
        interface = HTTPInterface(
            HTTPSettings(enabled=True, admin=HTTPAdminSettings(enabled=True)),
            EventGateway(store), environ={"PURIN_ADMIN_PASSWORD": password}, base_dir=tmp_path,
        )
        async with TestClient(TestServer(interface.create_app())) as client:
            headers = {"X-Forwarded-Proto": "https"}
            origin = str(client.make_url("/").origin().with_scheme("https"))
            async with client.post(
                "/admin/login", headers={**headers, "Origin": origin},
                data={"password": password}, allow_redirects=False,
            ) as login:
                assert login.status == 303
                cookie = login.cookies["__Host-purin-admin"].value
                headers["Cookie"] = "__Host-purin-admin=" + cookie

            async def page(url: str) -> BeautifulSoup:
                async with client.get(url, headers=headers, allow_redirects=False) as response:
                    assert response.status == 200
                    return BeautifulSoup(await response.text(), "html.parser")

            async def relocated(url: str) -> str:
                async with client.get(url, headers=headers, allow_redirects=False) as response:
                    assert response.status in (301, 302, 303, 307, 308)
                    return response.headers["Location"]

            for name, route in (("设备绑定", "/admin/devices"), ("Agent记忆", "/admin/memory")):
                html = await page(route)
                assert html.h1.get_text(strip=True) == name
                assert html.title.get_text(strip=True) == f"{name} · Purin"
                links = html.select("aside nav a")
                assert [(a.text, a["href"]) for a in links] == navigation
                assert [a.text for a in links if a.get("aria-current") == "page"] == [name]

            for route, (name, _) in sections.items():
                empty = await page(route)
                assert empty.h1.get_text(strip=True) == name
                assert empty.select_one("#record-browser") is None
                for link in empty.select(".record-views a"):
                    assert "conversation" not in parse_qs(urlsplit(link["href"]).query, True)
                    await page(link["href"])

            store.register_conversation("default", "local")
            store.register_conversation("selected", "local")
            assert urlsplit(await relocated("/admin/records")).path == "/admin/agent-runs"
            linked = await page("/admin/agent-runs?conversation=selected")
            for target in ("/admin/events", "/admin/agent-runs"):
                name, _ = sections[target]
                link = linked.select_one("aside nav").find("a", string=name)
                linked = await page(link["href"])
                current = linked.select("aside nav a[aria-current=page]")
                assert [a.text for a in current] == [name]
                assert urlsplit(current[0]["href"]).path == target
                assert linked.select_one("#record-browser")["data-conversation"] == "selected"

            for route, (name, views) in sections.items():
                initial = await page(route)
                assert initial.select_one("#record-browser")["data-view"] == next(iter(views))
                for view, label in views.items():
                    legacy = f"/admin/records?conversation=selected&view={view}"
                    destination = await relocated(legacy)
                    assert urlsplit(destination).path == route
                    html = await page(destination)
                    assert html.h1.get_text(strip=True) == name
                    assert name in html.title.get_text()
                    sidebar = html.select_one("aside nav")
                    assert [a.text for a in sidebar.select("a[aria-current=page]")] == [name]
                    for target, (sibling, _) in sections.items():
                        link = sidebar.find("a", string=sibling)
                        path = urlsplit(link["href"])
                        assert path.path == target
                        assert parse_qs(path.query)["conversation"] == ["selected"]

                    options = html.select(".record-views a")
                    assert [a.text for a in options] == list(views.values())
                    assert [a.text for a in options if a.get("aria-current") == "page"] == [label]
                    mount = html.select_one("#record-browser")
                    assert mount["data-view"] == view and mount["data-conversation"] == "selected"
                    for key, link in zip(views, options, strict=True):
                        path = urlsplit(link["href"])
                        assert path.path == route
                        params = parse_qs(path.query)
                        assert params["conversation"] == ["selected"]
                        assert params.get("view", [next(iter(views))]) == [key]

            for url, status in (
                ("/admin/agent-runs?view=conversation", 400),
                ("/admin/events?view=chat", 400),
                ("/admin/events?view=slice", 400),
                ("/admin/events?view=timeline", 400),
                ("/admin/records?view=unknown", 400),
                ("/admin/events?view=perception&view=record", 400),
                ("/admin/agent-runs?conversation=missing", 404),
            ):
                async with client.get(url, headers=headers, allow_redirects=False) as response:
                    assert response.status == status

    with SQLiteStore(records_storage_path=tmp_path) as store:
        asyncio.run(check(store))
