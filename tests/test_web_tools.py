import asyncio
import json
import threading

import pytest
from ddgs.ddgs import DDGS
from ddgs.engines.yandex import Yandex
from ddgs.exceptions import DDGSException, TimeoutException
from ddgs.results import TextResult
from pydantic import ValidationError

from purin.agent import ToolContext
from purin.agent.tools.web import WebFetchInput, WebSearchInput, create_web_tools
from purin.config import AppConfig, WebSettings

CTX = ToolContext(call_id="web", turn=1)
URL = "https://example.org/"


def test_web_configuration() -> None:
    legacy = {"api_key": "old", "base_url": URL, "api_key_env": "OLD_KEY", "timeout": 3}
    web = AppConfig.model_validate({"tools": {"web": legacy}}).tools.web
    assert web.model_dump() == {"enabled": True, "timeout": 3, "search_backend": "default"}
    assert create_web_tools(WebSettings(enabled=False)) == ()
    with pytest.raises(ValidationError):
        WebSettings.model_validate({"timout": 3})
    with pytest.raises(ValidationError):
        WebSettings.model_validate({"search_backend": "unknown"})


def test_yandex_search_uses_only_selected_ddgs_engine(monkeypatch: pytest.MonkeyPatch) -> None:
    def search(self, query):
        assert query == "文档"
        assert threading.current_thread() is not threading.main_thread()
        return [TextResult("文档", URL, "摘要"), TextResult("其他", URL + "2", "更多")]

    monkeypatch.setattr(DDGS, "text", lambda *a, **kw: pytest.fail("unexpected other engines"))
    monkeypatch.setattr(Yandex, "search", search)
    tool, _ = create_web_tools(WebSettings(search_backend="yandex"))
    args = WebSearchInput(query="文档", count=1)
    result = asyncio.run(tool.execute(args, CTX))
    assert json.loads(result.content)["results"] == [
        {"title": "文档", "url": URL, "summary": "摘要"}
    ]

    monkeypatch.setattr(Yandex, "search", lambda *a: None)
    assert asyncio.run(tool.execute(args, CTX)).is_error


def test_search_and_fetch_without_api_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    search, fetch = create_web_tools(WebSettings())
    assert [search.name, fetch.name] == ["web_search", "web_fetch"]
    assert set(search.definition.parameters["properties"]) == {"query", "count", "need_content"}
    calls = []

    def text(self, query, max_results, region, **kwargs):
        assert threading.current_thread() is not threading.main_thread()
        assert query == "文档" and max_results == 4 and region == "cn-zh"
        return [
            {"title": "Bad", "href": "/relative"},
            {"title": "Ad", "href": "https://www.bing.com/aclick?id=1"},
            *[{"title": str(n), "href": URL + str(n), "body": "摘要"} for n in range(5)],
        ]

    def extract(self, url, fmt):
        assert threading.current_thread() is not threading.main_thread()
        assert fmt == "text_markdown"
        calls.append(url)
        if url.endswith("1"):
            raise DDGSException("page unavailable")
        return {"url": url, "content": "# 文档\n\n正文"}

    monkeypatch.setattr(DDGS, "text", text)
    monkeypatch.setattr(DDGS, "extract", extract)
    args = WebSearchInput(query="文档", count=4)
    result = asyncio.run(search.execute(args, CTX))
    assert not result.is_error and not calls
    rows = json.loads(result.content)["results"]
    assert rows == [{"title": str(n), "url": URL + str(n), "summary": "摘要"} for n in range(4)]

    args.need_content = True
    result = asyncio.run(search.execute(args, CTX))
    rows = json.loads(result.content)["results"]
    assert sorted(calls) == [URL + str(n) for n in range(3)]
    assert rows[0]["content"] == rows[2]["content"] == "# 文档\n\n正文"
    assert "content" not in rows[1] and "content" not in rows[3]
    assert rows[1]["summary"] == "摘要"
    result = asyncio.run(fetch.execute(WebFetchInput(url=URL), CTX))
    assert json.loads(result.content) == {"title": "文档", "url": URL, "content": "# 文档\n\n正文"}


def test_fetch_respects_output_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(DDGS, "extract", lambda *a, **kw: {"content": "正文" * 20000})
    _, fetch = create_web_tools(WebSettings())
    ctx = ToolContext("web", 1, result_fits=lambda text: len(text.encode()) <= 512)
    result = asyncio.run(fetch.execute(WebFetchInput(url=URL), ctx))
    assert len(result.content.encode()) <= 512
    page = json.loads(result.content)
    assert page["truncated"] and page["url"] == URL and page["content"].startswith("正文")


def test_web_errors_are_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*args, **kwargs):
        raise TimeoutException("sensitive details")

    monkeypatch.setattr(DDGS, "text", fail)
    monkeypatch.setattr(DDGS, "extract", fail)
    search, fetch = create_web_tools(WebSettings())
    ctx = ToolContext("web", 1, result_fits=lambda text: len(text) <= 2)
    for tool, args in [(search, WebSearchInput(query="doc")), (fetch, WebFetchInput(url=URL))]:
        result = asyncio.run(tool.execute(args, ctx))
        assert result.is_error and result.content == "超时"


@pytest.mark.parametrize(
    "url", ["file:///test", "http://a@host", "https://localhost", "http://[::1]:99999"]
)
def test_invalid_urls(url: str) -> None:
    with pytest.raises(ValidationError):
        WebFetchInput(url=url)


def test_ddgs_rejects_internal_redirects(monkeypatch: pytest.MonkeyPatch) -> None:
    # Use real DDGS against a local HTTP fixture, substituting only the public TCP destination.
    opened = []
    open_connection = asyncio.open_connection

    async def redirect(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(
            b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1/\r\nContent-Length: 0\r\n\r\n"
        )
        await writer.drain()
        writer.close()

    async def check():
        async with await asyncio.start_server(redirect, "127.0.0.1", 0) as server:

            async def open_fixture(host, port):
                opened.append(host)
                return await open_connection("127.0.0.1", server.sockets[0].getsockname()[1])

            monkeypatch.setattr(asyncio, "open_connection", open_fixture)
            _, fetch = create_web_tools(WebSettings(timeout=3))
            result = await fetch.execute(WebFetchInput(url="http://93.184.216.34/"), CTX)
            assert result.is_error and "超时" not in result.content
            assert opened == ["93.184.216.34"]

    asyncio.run(check())
