import asyncio
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer
from bs4 import BeautifulSoup

from purin.config.models import HTTPAdminSettings, HTTPSettings, SupportAgentSettings
from purin.events.ingress.gateway import EventGateway
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.admin.memory_reader import read_document
from purin.interfaces.http import HTTPInterface
from purin.memory.vault import MemoryVault


def test_memory_directory_and_direct_links(tmp_path: Path) -> None:
    vault = MemoryVault(tmp_path / "vault")
    vault.initialize()
    nested = "note/历史/原稿/十二月/协作 & 交流.md"
    password = "local-memory-reader-test"

    async def check(store: SQLiteStore) -> None:
        interface = HTTPInterface(
            HTTPSettings(enabled=True, admin=HTTPAdminSettings(enabled=True)),
            EventGateway(store),
            memory_vaults={"local": vault},
            environ={"PURIN_ADMIN_PASSWORD": password},
            base_dir=tmp_path,
        )
        async with TestClient(TestServer(interface.create_app())) as client:
            headers = {"X-Forwarded-Proto": "https"}
            async with client.get("/admin/memory", headers=headers, allow_redirects=False) as page:
                assert page.status == 303 and page.headers["Location"] == "/admin/login"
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

            async with client.get("/admin/memory", headers=headers) as page:
                assert page.status == 200
                html = BeautifulSoup(await page.text(), "html.parser")
                labels = [s.get_text(strip=True) for s in html.select("#memory-directory summary")]
                assert labels == ["角色", "用户档案", "共享黑板", "笔记", "日志"]
                empty = html.select_one("#memory-preview")
                assert empty is not None and "暂无记忆文件" in empty.get_text()

            store.support.configure(SupportAgentSettings(enabled=True), {"local"})
            vault.initialize_support_plan()
            vault.resolve("support/focus.md").write_text("旧关注项", encoding="utf-8")
            async with client.get("/admin/memory?path=support/plan.md", headers=headers) as page:
                assert page.status == 200
                html = BeautifulSoup(await page.text(), "html.parser")
                labels = [s.get_text(strip=True) for s in html.select("#memory-directory summary")]
                assert labels == ["角色", "用户档案", "共享黑板", "支援计划", "笔记", "日志"]
                links = html.select('[data-area="support"] a')
                assert [link["title"] for link in links] == ["support/plan.md"]
                assert links[0].get_text(strip=True) == "支援计划"
                assert "旧关注项" not in html.get_text()
            vault.resolve("agent-character/character.md").write_text("# 角色设定", encoding="utf-8")
            path = vault.resolve(nested)
            path.parent.mkdir(parents=True)
            content = (
                "---\ntitle: 协作笔记\ntags: [协作, 评审]\nsources: [about-user/profile.md]\n"
                "updated_at: 2026-12-07\n---\n# 协作笔记\n\n**先说结论**\n\n"
                "<script>reader()</script>\n\n![外部图片](https://example.org/picture)"
            )
            path.write_text(content, encoding="utf-8")
            async with client.get("/admin/memory", headers=headers) as page:
                html = BeautifulSoup(await page.text(), "html.parser")
                link = html.select_one("#memory-directory a[aria-current=page]")
                assert link is not None and link.get_text(strip=True) == "协作笔记"
                href = link["href"]
                assert isinstance(href, str)
            async with client.get(href, headers={**headers, "HX-Request": "true"}) as page:
                assert page.status == 200
                html = BeautifulSoup(await page.text(), "html.parser")
                assert html.find("html") is None
                reader = html.select_one("#memory-preview")
                assert reader is not None and reader.code is not None
                assert reader.code.get_text() == nested
                assert [h.get_text() for h in reader.find_all(["h1", "h2"])] == ["协作笔记"]
                assert reader.strong is not None and reader.strong.get_text() == "先说结论"
                assert reader.select("script, img") == []
                assert "<script>reader()</script>" in reader.get_text()
                assert "协作、评审" in reader.get_text()
                assert "about-user/profile.md" in reader.get_text()
            assert path.read_text(encoding="utf-8") == content
            for invalid in ("note/missing.md", "note/a/b/c/d/file.md", "../private.md", "note/.x"):
                async with client.get(
                    "/admin/memory",
                    headers=headers,
                    params={"path": invalid},
                ) as page:
                    assert page.status == 404
            async with client.get("/admin/memory?path=a&path=b", headers=headers) as page:
                assert page.status == 400

    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        asyncio.run(check(store))


def test_memory_reader_handles_vault_formats(tmp_path: Path) -> None:
    vault = MemoryVault(tmp_path / "vault")
    vault.initialize()
    fixtures = {
        "note/bad.md": "---\nunknown: <raw>\n---\n# 原稿\n\n保留正文",
        "note/old.md": "---\ntags: [遗留]\n没有结尾也可读取",
        "note/daily/2026-12-08.md": (
            "# 当日记录\n\n概览\n<!-- purin-perception: 1234567890abcdef1234567890abcdef -->"
        ),
        "blackboard/shared.md": "<!-- updated_at: 2026-12-08T08:00:00+08:00 -->\n\n# 交班\n\n待办",
        "note/sections.md": "---\ntitle: 笔记\n---\n# 第一章\n\n仅供参考",
    }
    for path, content in fixtures.items():
        target = vault.resolve(path)
        target.parent.mkdir(exist_ok=True)
        target.write_text(content, encoding="utf-8")
    documents = {
        str(item["path"]): read_document(vault, item)
        for item in vault.list_files(max_depth=5)
        if not item["is_dir"]
    }
    malformed = documents["note/bad.md"]
    header = malformed["frontmatter"]
    assert header is not None and header.strip() == "unknown: <raw>"
    assert malformed["document_title"] == "原稿"
    assert "保留正文" in malformed["preview"]
    assert malformed["file_info"] == []
    assert "没有结尾也可读取" in documents["note/old.md"]["preview"]
    daily = documents["note/daily/2026-12-08.md"]
    assert "概览" in daily["preview"] and "purin-perception" not in daily["preview"]
    board = documents["blackboard/shared.md"]
    assert board["document_title"] == "交班" and "updated_at" not in board["preview"]
    assert documents["note/sections.md"]["document_title"] == "笔记"
    assert "第一章" in documents["note/sections.md"]["preview"]
