"""A real discovery pass through the chat timeline, activity projection, web tools and inbox."""

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from ddgs.exceptions import TimeoutException

from purin.agent import (
    AgentContext,
    AssistantMessage,
    MaxTurnsExceeded,
    ModelEvent,
    ToolCall,
    ToolContext,
    ToolResult,
    ToolResultMessage,
    UserMessage,
)
from purin.agent.tools import web
from purin.agent.tools.support import SupportSession
from purin.config import WebSettings
from purin.config.models import SupportAgentSettings
from purin.events.core.types import Device
from purin.events.ingress.gateway import EventGateway
from purin.events.runtime.support_worker import SupportWorker, parse_support_startup_sections
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault

NOW = datetime(2026, 12, 16, 1, tzinfo=UTC)
SOURCE = "https://docs.example.org/esp32/upload"
MATERIAL = {
    "name": "ESP32 烧录超时排查.md",
    "summary": "换线无效后，先验证能否进入下载模式",
    "content": f"按开发板手册进入下载模式，观察能否识别芯片。仍超时再核对串口。来源 {SOURCE}",
}


def call(name: str, /, **kw: Any) -> AssistantMessage:
    return AssistantMessage(tool_calls=(ToolCall(name, name, kw),), finish_reason="tool_calls")


class Research:
    def __init__(self) -> None:
        self.prompts: list[str] = []
        self.interfaces: list[tuple[str, set[str]]] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        last = context.messages[-1]
        if not isinstance(last, ToolResultMessage):
            assert isinstance(last, UserMessage)
            self.prompts.append(last.text)
            self.interfaces.append((context.system_prompt, {t.name for t in context.tools}))
            if "作息提醒复查" in last.text:
                yield AssistantMessage("已有事项暂无变化。")
                return
            assert {
                "web_search",
                "user_inbox_write",
                "schedule_write",
            } <= self.interfaces[-1][1]
            assert "event_query" in context.system_prompt
            assert "正文默认 200 字以内" in context.system_prompt
            assert "用户明确要详版时再展开" in context.system_prompt
            yield call("event_query", query="esp32")
            return
        assert not last.is_error, last.content
        if last.name == "event_query":
            assert "换了两根" in last.content and "hidden-value" not in last.content
            assert "ESP32 esptool timeout" in json.loads(last.content)["perception"][0]["text"]
            assert "raw keys" not in last.content
            yield call("web_search", query="ESP32 esptool timeout")
        elif last.name == "web_search":
            assert SOURCE in last.content
            yield call("web_fetch", url=SOURCE)
        elif last.name == "web_fetch":
            assert "下载模式" in last.content
            yield call("user_inbox_write", **MATERIAL)
        else:
            assert last.name == "user_inbox_write" and not json.loads(last.content)["staged"]
            yield AssistantMessage("整理了一份排查步骤。")


def test_discover_research_and_silently_deliver(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests = []

    def search(args: web.WebSearchInput, settings: WebSettings) -> list[dict[str, str]]:
        requests.append(args.query)
        return [{"url": SOURCE, "title": "烧录故障排查"}]

    async def fetch(url: str, _timeout: int) -> str:
        requests.append(url)
        return "# 烧录故障排查\n请确认芯片进入下载模式。"

    monkeypatch.setattr(web, "_search", search)
    monkeypatch.setattr(web, "extract", fetch)

    async def scenario() -> None:
        now = NOW
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
            store.register_device(Device(device_id="pc", user_id="u"))
            store.register_conversation("chat", "u")
            store.register_conversation("other", "u")
            r = store.support
            r.configure(SupportAgentSettings(allow_perception=True, mode="prepare_only"), {"u"})
            gateway = EventGateway(store)
            store.sessions.acquire_scheduler("a", lease_seconds=10 * 3600)
            chat = gateway.conversation.connect("pc", "chat")
            for question, answer in [
                ("ESP32 烧录时一直超时，怎么排查？", "先试一根数据线。"),
                ("换了两根还是超时。\napi_key=hidden-value", "还需要确认芯片型号。"),
            ]:
                await chat.send(question, occurred_at=now)
                job = store.sessions.claim_next()
                assert job
                assert store.sessions.finish_reply_attempt(
                    job.job_id,
                    messages=(
                        *store.sessions.get_run_messages(job.job_id),
                        AssistantMessage(answer),
                    ),
                    response=answer,
                )
                now += timedelta(seconds=1)
            pc = gateway.perception.connect("pc", conversation_id="chat")
            start = now
            now += timedelta(minutes=2)
            await pc.observe(
                "desktop.window_span",
                {
                    "foreground_app": "Code",
                    "window_title": "实验项目 - ESP32 esptool timeout",
                    "started_at": start.isoformat(),
                    "ended_at": now.isoformat(),
                    "duration_seconds": 120,
                    "input_segments": [{"occurred_at": start.isoformat(), "text": "raw keys"}],
                },
                occurred_at=now,
            )
            store.for_you.deliver_material(
                "u", "other", name="foreign.md", summary="other", content=MATERIAL["content"]
            )
            board = "# 当前进展\n\n正在排查 ESP32 烧录超时"
            vault.resolve("blackboard/shared.md").write_text(board, encoding="utf-8")
            model = Research()
            worker = SupportWorker(store, {"u": vault}, model)
            worker.tool_factory = lambda _u, _room: web.create_web_tools(WebSettings())
            now += timedelta(hours=4)
            # An unrelated review at exactly the same time used to swallow discovery.
            r.enqueue("u", "chat", "review", "作息提醒复查", r.now(), r.now() + 3600)
            await worker.scan("u")
            await worker.work("u")
            assert r.one(
                "SELECT 1 FROM support_candidates WHERE kind='discovery' AND state='pending'"
            )
            await worker.work("u")
            assert requests == ["ESP32 esptool timeout", SOURCE]
            assert model.interfaces[0] == model.interfaces[1]
            review, discovery = model.prompts
            assert "作息提醒复查" in review and "作息提醒复查" not in discovery
            assert "自主发现" in discovery and board in discovery
            assert "换了两根" not in discovery and "ESP32 esptool timeout" not in discovery
            assert all(x not in discovery for x in ("raw keys", "hidden-value", "foreign.md"))
            assert "规则与近 7 日效果" not in discovery and "触发规则" not in discovery
            overview = store.for_you.overview("u", "chat")
            (file,) = overview["materials"]
            assert not overview["focuses"] and not file["read"]
            assert store.for_you.entry("u", "chat", file["id"])["content"] == MATERIAL["content"]
            assert not r.one("PRAGMA table_info(support_handoffs)")
            assert not r.one("PRAGMA table_info(support_focus)")
            assert not r.one("SELECT 1 FROM user_notifications")
            assert not store.list_events("notification", user_id="u")

            candidate = r.fetch("SELECT * FROM support_candidates WHERE kind='discovery'")
            history = [
                json.loads(row["message"])
                for row in r.rows(
                    "SELECT message FROM agent_run_messages WHERE run_id=? "
                    "AND json_extract(message,'$.name')='event_query'",
                    candidate["run_id"],
                )
            ]
            assert len(history) == 1
            assert json.loads(history[0]["content"]) == {
                "conversation_hits": 1,
                "notification_hits":0,
                "record_hits":0,
                "chat_context": 2,
                "perception_hits": 1,
            }
            updated = worker.context(candidate)
            assert MATERIAL["name"] in updated and file["id"] in updated
            assert MATERIAL["content"] not in updated
            preview, parts = await worker.preview_startup("u", "chat")
            sections = {part["id"]: part["content"] for part in parts}
            assert board in sections["support-blackboard"]
            assert "数据线" not in preview and "换了两根" not in preview
            assert MATERIAL["summary"] in sections["support-inbox"]
            for content in sections.values():
                assert content in preview
            for excluded in ("运行结构已隐藏", "hidden-value", "raw keys", "foreign.md"):
                assert excluded not in preview
            assembled, recorded = parse_support_startup_sections("", updated)
            assert updated in assembled and recorded[4] == parts[4]
            now += timedelta(hours=4)
            await worker.scan("u")
            assert not r.one("SELECT 1 FROM support_candidates WHERE state='pending'")
            now += timedelta(days=8)
            stale = worker.context(candidate)
            assert "实验项目" not in stale and "数据线" not in stale and "换了两根" not in stale

    asyncio.run(scenario())


def test_support_protects_private_queries_and_avoids_duplicate_materials(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(SupportAgentSettings(mode="prepare_only"), {"u"})
        stage = SupportSession(r, "u", "chat", r.state("u")["policy_epoch"])
        worker = SupportWorker(store, {}, None)
        worker.tool_factory = lambda _u, _room: web.create_web_tools(WebSettings())
        tools = {t.name: t for t in worker.tools(stage)}

        def invoke(name: str, /, **args: Any) -> ToolResult:
            async def run() -> ToolResult:
                t = tools[name]
                return await t.execute(t.parameters.model_validate(args), ToolContext("call", 1))

            return asyncio.run(run())

        assert "support_message" not in tools
        assert invoke("user_inbox_write", kind="followup", title="猜测", next_step="提醒").is_error
        info = invoke("user_inbox_write", **MATERIAL)
        assert not info.is_error
        assert invoke("user_inbox_write", **{**MATERIAL, "name": "换个标题.md"}).is_error
        assert invoke("user_inbox_write", **{**MATERIAL, "content": "更新内容"}).is_error
        assert not invoke(
            "user_inbox_write", name="指南.md", summary="工具", content="另一份资料"
        ).is_error
        assert len(store.for_you.overview("u", "chat")["materials"]) == 2
        with store._transaction():
            stage.commit()
        assert len(store.for_you.overview("u", "chat")["materials"]) == 2
        key = json.loads(info.content)["id"]
        stage = SupportSession(r, "u", "chat", r.state("u")["policy_epoch"])
        tools = {t.name: t for t in worker.tools(stage)}
        assert invoke("web_search", query="查 test@example.org 的设备").is_error
        assert invoke("web_fetch", url=SOURCE + "?token=example").is_error
        assert invoke("user_inbox_write", **MATERIAL).is_error
        edit = dict(id=key, expected_version=1, content=MATERIAL["content"] + "\n补充")
        assert not invoke("user_inbox_edit", **edit).is_error
        with store._transaction():
            stage.commit()
        assert store.for_you.entry("u", "chat", key)["version"] == 2
        store.for_you.material("u", "chat", key, "archive")
        stage = SupportSession(r, "u", "chat", r.state("u")["policy_epoch"])
        tools = {t.name: t for t in worker.tools(stage)}
        assert invoke("user_inbox_edit", id=key, expected_version=2, summary="改动").is_error
        assert invoke("user_inbox_write", **MATERIAL).is_error


@pytest.mark.parametrize("outcome", ["timeout", "empty", "ok", "yandex"])
def test_support_search_fallback_and_page_budget(
    monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    calls: list[str] = []

    def search(args: web.WebSearchInput, cfg: WebSettings) -> list[dict[str, str]]:
        calls.append(cfg.search_backend)
        assert cfg.timeout <= 7
        if cfg.search_backend == "default":
            if outcome == "timeout":
                raise TimeoutException("unreachable")
            if outcome == "empty":
                return []
        return [{"title": "手册", "url": SOURCE}, {"title": "慢网页", "url": SOURCE + "/slow"}]

    async def fetch(url: str, seconds: int) -> str:
        assert seconds <= 10
        if url.endswith("/slow"):
            raise TimeoutError
        return "有效正文"

    monkeypatch.setattr(web, "_search", search)
    monkeypatch.setattr(web, "extract", fetch)
    config = WebSettings(search_backend="yandex" if outcome == "yandex" else "default")
    lookup, _ = web.create_web_tools(config, support=True)

    async def run() -> ToolResult:
        params = lookup.parameters.model_validate({"query": "public docs"})
        return await lookup.execute(params, ToolContext("search", 1))

    result = asyncio.run(run())
    assert not result.is_error
    items = json.loads(result.content)["results"]
    assert items[0]["content"] == "有效正文" and "content" not in items[1]
    expected = [config.search_backend] + (["yandex"] if outcome in {"empty", "timeout"} else [])
    assert calls == expected
    assert config.timeout == 45


def test_support_search_keeps_results_when_page_read_exceeds_total_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def search(args: web.WebSearchInput, cfg: WebSettings) -> list[dict[str, str]]:
        return [{"title": "文档", "url": SOURCE}, {"title": "另一个", "url": SOURCE + "/more"}]

    async def fetch(url: str, seconds: int) -> str:
        if url != SOURCE:
            await asyncio.Event().wait()
        return "返回成功"

    monkeypatch.setattr(web, "_support_search", search)
    monkeypatch.setattr(web, "extract", fetch)
    tool, _ = web.create_web_tools(WebSettings(timeout=0.05), support=True)

    async def run() -> ToolResult:
        args = tool.parameters.model_validate({"query": "public docs"})
        return await tool.execute(args, ToolContext("search", 1))

    result = asyncio.run(run())
    assert not result.is_error
    rows = json.loads(result.content)["results"]
    assert len(rows) == 2 and rows[0]["content"] == "返回成功" and "content" not in rows[1]


def test_support_keeps_tools_on_every_turn_and_allows_repeated_research(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests = []

    def search(args: web.WebSearchInput, cfg: WebSettings) -> list[dict[str, str]]:
        requests.append(args.query)
        return [{"url": SOURCE, "title": "文档"}]

    class Persistent:
        turn = 0

        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            self.turn += 1
            assert f"第 {self.turn}/16 轮" in context.system_prompt
            tools = {t.name for t in context.tools}
            last = context.messages[-1]
            assert {
                "web_search",
                "web_fetch",
                "event_query",
                "schedule_write",
                "user_inbox_write",
            } <= tools
            if self.turn > 1:
                assert isinstance(last, ToolResultMessage) and not last.is_error
            if self.turn <= 3:
                yield call("web_search", query=f"docs {self.turn}")
            elif self.turn <= 6:
                yield call("web_fetch", url=SOURCE + str(self.turn))
            elif self.turn == 7:
                yield call("user_inbox_write", **MATERIAL)
            elif self.turn == 8:
                yield call("memory_write", path="support/plan.md", content="# 支援计划\n- 核对型号")
            elif self.turn in (9, 10):
                yield call(
                    "schedule_write",
                    title=f"复查 {self.turn}",
                    trigger_at=(NOW + timedelta(days=self.turn)).isoformat(),
                )
            else:
                yield AssistantMessage("已整理。")

    async def fetch(url: str, _timeout: int) -> str:
        requests.append(url)
        return "# 测试文档"

    monkeypatch.setattr(web, "extract", fetch)
    monkeypatch.setattr(web, "_search", search)
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(SupportAgentSettings(allow_web=True), {"u"})
        store.sessions.acquire_scheduler("a")
        r.enqueue("u", "chat", "discovery", "自主发现", r.now(), r.now() + 1200)
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        model = Persistent()
        worker = SupportWorker(store, {"u": vault}, model)
        worker.tool_factory = lambda _u, _room: web.create_web_tools(WebSettings())
        asyncio.run(worker.work("u"))
        assert requests == ["docs 1", "docs 2", "docs 3", SOURCE + "4", SOURCE + "5", SOURCE + "6"]
        assert model.turn == 11
        assert r.fetch("SELECT count(*) FROM schedules")[0] == 2
        assert "核对型号" in vault.read_text("support/plan.md")
        assert r.fetch("SELECT state FROM support_candidates")[0] == "completed"
        assert len(store.for_you.overview("u", "chat")["materials"]) == 1


def test_turn_exhaustion_keeps_delivery_without_restarting_the_same_work(tmp_path: Path) -> None:
    class Exhausted:
        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            assert "第 1/1 轮" in context.system_prompt
            yield call("user_inbox_write", **MATERIAL)

    with SQLiteStore(clock=lambda: NOW) as store:
        store.register_conversation("chat", "u")
        store.sessions.acquire_scheduler("a")
        r = store.support
        r.configure(SupportAgentSettings(max_turns=1), {"u"})
        r.enqueue("u", "chat", "discovery", "自主发现", r.now(), r.now() + 1200)
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        worker = SupportWorker(store, {"u": vault}, Exhausted())
        with pytest.raises(MaxTurnsExceeded):
            asyncio.run(worker.work("u"))
        assert tuple(r.fetch("SELECT state,attempts FROM support_candidates")) == ("failed", 1)
        assert r.fetch("SELECT count(*) FROM user_materials")[0] == 1


def test_autonomous_follow_up_from_discovery_to_resolution(tmp_path: Path) -> None:
    now = NOW

    class FollowUp:
        wakes: list[str] = []
        tools: set[str] = set()

        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            names = {t.name for t in context.tools}
            assert "support_focus" not in names
            if self.tools:
                assert names == self.tools
            self.tools = names
            last = context.messages[-1]
            if isinstance(last, UserMessage):
                self.wakes.append(last.text)
                if len(self.wakes) == 1:
                    assert "自主发现" in last.text
                    yield call(
                        "schedule_write",
                        trigger_at=(now + timedelta(minutes=5)).isoformat(),
                        title="确认已读完",
                    )
                else:
                    assert "日程到点" in last.text and "确认已读完" in last.text
                    yield AssistantMessage("已结束跟进。")
                return
            assert isinstance(last, ToolResultMessage) and not last.is_error
            assert last.name == "schedule_write" and json.loads(last.content)["staged"]
            yield AssistantMessage("等待读完。")

    vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
    vault.initialize()
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(SupportAgentSettings(allow_perception=True, merge_seconds=0), {"u"})
        model = FollowUp()
        worker = SupportWorker(store, {"u": vault}, model)
        store.sessions.acquire_scheduler("a", lease_seconds=6 * 3600)
        r.signal(
            "u",
            "chat",
            "reader.progress",
            "activity:1",
            r.now(),
            {"book_id": "db", "at_end": False},
        )
        now += timedelta(hours=4)
        asyncio.run(worker.scan("u"))
        asyncio.run(worker.work("u"))
        assert r.one("SELECT 1 FROM schedules WHERE triggered_at IS NULL")
        assert not r.one("PRAGMA table_info(support_focus)")
        assert not store.for_you.overview("u", "chat")["focuses"]
        now += timedelta(minutes=2)
        r.signal(
            "u", "chat", "reader.progress", "activity:2", r.now(), {"book_id": "db", "at_end": True}
        )
        asyncio.run(worker.scan("u"))
        asyncio.run(worker.work("u"))
        assert len(model.wakes) == 1
        now += timedelta(minutes=3)
        assert store.schedules.dispatch_due_schedules() == 1
        asyncio.run(worker.scan("u"))
        asyncio.run(worker.work("u"))
        assert r.one("SELECT 1 FROM schedules WHERE triggered_at IS NOT NULL")
        assert len(model.wakes) == 2 and not r.one("SELECT 1 FROM user_notifications")


def test_all_support_context_and_one_plan(tmp_path: Path) -> None:
    vault = MemoryVault(tmp_path / "vault")
    vault.initialize()
    old = vault.resolve("support/history/2026-12-15.md")
    old.parent.mkdir()
    old.write_text("上周决策", encoding="utf-8")
    vault.resolve("support/focus.md").write_text("旧关注事项", encoding="utf-8")
    vault.initialize_support_plan()
    plan = "# 支援计划\n\n## 烧录超时\n" + "- 排查进度\n" * 300 + "下一步试下载模式"
    board = "# 共享黑板\n\n" + "现场情况\n" * 180 + "已换线"
    vault.resolve("support/plan.md").write_text(plan, encoding="utf-8")
    vault.resolve("blackboard/shared.md").write_text(board, encoding="utf-8")
    vault.initialize_support_plan()
    assert [p.name for p in (vault.root / "support").iterdir()] == ["plan.md"]
    assert len(list((vault.root / ".trash").iterdir())) == 2
    for i in range(201):
        vault.resolve(f"note/{i}.md").write_text(f"# 笔记{i}\n摘要{i}", encoding="utf-8")
    archived = vault.resolve("note/archive/old.md")
    archived.parent.mkdir()
    archived.write_text("---\nsummary: 旧板子\n---\n# 板型\n不能放入概览", encoding="utf-8")
    with SQLiteStore(clock=lambda: NOW) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(SupportAgentSettings(allow_perception=True), {"u"})
        for i in range(8):
            store.for_you.deliver_material(
                "u", "chat", name=f"资料{i}.md", summary=f"说明{i}", content="正文不在概览里"
            )
        for i in range(5):
            store.for_you.publish_followup("u", "chat", title=f"跟进{i}", next_step=f"行动{i}")
        worker = SupportWorker(store, {"u": vault}, None)
        assembled, parts = asyncio.run(worker.preview_startup("u", "chat"))
        assert [p["title"] for p in parts] == [
            "基础提示词",
            "用户画像",
            "记忆概览",
            "本次唤醒",
            "共享黑板",
            "支援计划",
            "最近事项",
        ]
        notes = parts[2]["content"]
        assert all(f"note/{i}.md" in notes for i in range(201))
        assert "已归档" in notes and "旧板子" in notes and "不能放入概览" not in notes
        assert board in parts[4]["content"] and plan in parts[5]["content"]
        recent = parts[6]["content"]
        assert all(f"资料{i}.md" in recent for i in range(8))
        assert all(f"行动{i}" in recent for i in range(5))
        assert all(
            t not in assembled for t in ("上周决策", "旧关注事项", "隐藏的限制", "正文不在概览里")
        )
        assert not any(m["read"] for m in store.for_you.overview("u", "chat")["materials"])


@pytest.mark.parametrize("succeed", [False, True])
def test_agent_writes_plan_and_notes_before_final_reply(tmp_path: Path, succeed: bool) -> None:
    vault = MemoryVault(tmp_path / "vault")
    vault.initialize()
    vault.initialize_support_plan()
    original = vault.read_text("support/plan.md")
    plan = "# 支援计划\n\n- ESP32 尚未解决，接下来核实串口。"
    details = "# ESP32\n\n换线后仍然超时。\n\n完整排查过程。"

    class Planner:
        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            last = context.messages[-1]
            if isinstance(last, UserMessage):
                assert original.strip() in last.text
                assert "不能证明人在场" in context.system_prompt
                assert "近期需要你继续行动" in context.system_prompt
                assert "不要重复读取" in context.system_prompt
                yield call("memory_write", path="support/plan.md", content=plan)
                return
            assert isinstance(last, ToolResultMessage) and not last.is_error
            assert vault.read_text("support/plan.md") == plan
            if last.name == "memory_read":
                assert "接下来核实串口" in json.loads(last.content)["content"]
                yield call("memory_write", path="note/projects/ESP32.md", content=details)
                return
            assert json.loads(last.content)["saved"]
            if json.loads(last.content)["path"] == "support/plan.md":
                yield call("memory_read", path="support/plan.md")
            elif succeed:
                yield AssistantMessage("已记录。")
            else:
                raise RuntimeError("failed before commit")

    with SQLiteStore(clock=lambda: NOW) as store:
        store.register_conversation("chat", "u")
        store.sessions.acquire_scheduler("a")
        r = store.support
        r.configure(SupportAgentSettings(mode="prepare_only"), {"u"})
        r.enqueue("u", "chat", "discovery", "自主发现", r.now(), r.now() + 1200)
        worker = SupportWorker(store, {"u": vault}, Planner())
        if not succeed:
            with pytest.raises(RuntimeError, match="failed before commit"):
                asyncio.run(worker.work("u"))
            assert r.fetch("SELECT state FROM support_candidates")[0] == "failed"
        else:
            asyncio.run(worker.work("u"))
        assert vault.read_text("support/plan.md") == plan
        assert vault.read_text("note/projects/ESP32.md") == details
        assert not r.one("PRAGMA table_info(support_focus)")
        _, parts = asyncio.run(worker.preview_startup("u", "chat"))
        assert "换线后仍然超时" in parts[2]["content"] and "完整排查过程" not in parts[2]["content"]
        assert plan in parts[5]["content"]


def test_bad_timer_and_exhaustion_keep_plan_and_inbox(tmp_path: Path) -> None:
    class LastTurn:
        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            yield AssistantMessage(
                tool_calls=(
                    ToolCall("p", "memory_write", {"path": "support/plan.md", "content": plan}),
                    ToolCall("i", "user_inbox_write", MATERIAL),
                    ToolCall(
                        "t",
                        "schedule_write",
                        {"title": "bad timer", "trigger_at": NOW.isoformat()},
                    ),
                ),
                finish_reason="tool_calls",
            )

    plan = "# 支援计划\n- 烧录超时，等待核实芯片型号。"
    vault = MemoryVault(tmp_path / "memory")
    vault.initialize()
    with SQLiteStore(clock=lambda: NOW) as store:
        store.register_conversation("chat", "u")
        store.sessions.acquire_scheduler("a")
        r = store.support
        r.configure(SupportAgentSettings(max_turns=1), {"u"})
        r.enqueue("u", "chat", "discovery", "recent", r.now(), r.now() + 1200)
        worker = SupportWorker(store, {"u": vault}, LastTurn())
        with pytest.raises(MaxTurnsExceeded):
            asyncio.run(worker.work("u"))
        assert vault.read_text("support/plan.md") == plan
        assert len(store.for_you.overview("u", "chat")["materials"]) == 1
        assert not r.one("SELECT 1 FROM schedules")
        assert r.one("SELECT 1 FROM agent_run_messages WHERE message LIKE '%PAST_SLOT%'")
        assert r.fetch("SELECT state FROM support_candidates")[0] == "failed"
