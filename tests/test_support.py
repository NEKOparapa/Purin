"""Support runs use real scheduler, vault, schema and tools with deterministic offline models."""

import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from purin.agent import (
    AgentContext,
    AssistantMessage,
    ModelEvent,
    ToolCall,
    ToolContext,
    ToolResult,
    ToolResultMessage,
    UserMessage,
)
from purin.agent.tools.conversation.replies import user_message_tool
from purin.agent.tools.support import SupportSession
from purin.config.models import SupportAgentSettings
from purin.events.core.support import Daily, daily_slots
from purin.events.core.types import Device, EventError, EventInput
from purin.events.ingress.gateway import EventGateway
from purin.events.runtime.support_worker import SupportWorker
from purin.events.storage.schema import SCHEMA_VERSION
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault
from purin.memory.vault import content_hash

NOW = datetime(2026, 12, 16, 10, tzinfo=UTC)
END = (NOW + timedelta(days=3)).isoformat()


def call(name: str, /, **kw: Any) -> AssistantMessage:
    return AssistantMessage(
        tool_calls=(ToolCall("tool_" + name, name, kw),), finish_reason="tool_calls"
    )


def configure(store: SQLiteStore, **kw: Any) -> None:
    store.register_device(Device(device_id="reader", user_id="u"))
    store.register_conversation("chat", "u")
    store.support.configure(
        SupportAgentSettings(
            enabled=True, mode="proactive", merge_seconds=0, allow_perception=True, **kw
        ),
        {"u"},
    )


def test_v57_upgrade_preserves_owner_and_children(tmp_path: Path) -> None:
    path = tmp_path / "legacy"
    sql = (Path(__file__).parents[1] / "src/purin/events/storage/schema.sql").read_text(
        encoding="utf-8"
    )
    before = sqlite3.connect(path)
    before.executescript(sql.replace("'perception','memory','support'", "'perception','memory'"))
    before.executescript("""
        INSERT INTO agent_runs(id,user_id,agent,channel,started_at)
            VALUES(8,'u','perception','batch','2026-01-01');
        INSERT INTO agent_run_messages VALUES(8,1,'today','test');
        INSERT INTO agent_tool_receipts VALUES(1,8,NULL,'ok',8);
        INSERT INTO background_action_calls VALUES(8,'call','digest',1,'res');
        INSERT INTO perception_daily_publications VALUES('u',8,'content');
        INSERT INTO perception_run_triggers VALUES(8,3,2,0,0,1,NULL);
        PRAGMA user_version=57;
    """)
    before.close()
    with SQLiteStore(path) as store:
        r = store.support
        assert r.fetch("PRAGMA user_version")[0] == SCHEMA_VERSION
        assert not r.rows("PRAGMA foreign_key_check")
        assert r.fetch("SELECT message FROM agent_run_messages WHERE run_id=8")[0] == "test"
        assert r.fetch("SELECT first_reader FROM agent_tool_receipts")[0] == 8
        assert r.fetch("SELECT resource_id FROM background_action_calls")[0] == "res"
        assert r.fetch("SELECT document FROM perception_daily_publications")[0] == "content"
        assert r.fetch("SELECT bucket_score FROM perception_run_triggers")[0] == 3
        r.db.execute(
            "INSERT INTO agent_runs VALUES(9,'u','support',"
            "'check','today',NULL,'running',NULL,NULL)"
        )


def seed(store: SQLiteStore) -> SupportSession:
    r = store.support
    stage = SupportSession(r, "u", "chat", r.state("u")["policy_epoch"])
    r.signal("u", "chat", "reader.progress", "activity:1", r.now(), {"book_id": "db"})
    return stage


def invoke(stage: SupportSession, name: str, /, **kw: Any) -> Any:
    t = next(t for t in stage.tools() if t.name == name)

    async def run() -> ToolResult:
        return await t.execute(t.parameters.model_validate(kw), ToolContext("call", 1, "run"))

    result = asyncio.run(run())
    if result.is_error:
        raise ValueError(result.content)
    return json.loads(result.content)


def schedule(stage: SupportSession, **kw: Any) -> str:
    receipt = invoke(stage, "schedule_write", title="What next?", until_at=END, **kw)
    assert receipt["staged"] and receipt["item"]["revision"] == 1
    return str(receipt["schedule_id"])


def test_stage_policy_and_scope(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        configure(store)
        r = store.support
        stage = seed(store)
        assert not r.rows("PRAGMA table_info(support_focus)")
        on = dict(daily_time="21:00")
        rid = schedule(stage, **on)
        with pytest.raises(ValueError, match="DUPLICATE"):
            schedule(stage, **on)
        with pytest.raises(ValueError, match="VERSION_CONFLICT"):
            invoke(stage, "schedule_edit", id=rid, title="Updated", expected_version=3)
        with pytest.raises(ValueError, match="signal"):
            schedule(stage, signal="mobile.location")
        with pytest.raises(ValueError, match="preview_token"):
            schedule(stage, **on, preview_token="fake")
        with store._transaction():
            stage.commit()
            r.discovery.scan("u")
            assert not r.rows("SELECT * FROM schedule_runs")
            r.signal("u", "other", "reader.progress", "activity:2", r.now(), {"book_id": "db"})
            for _ in range(2):
                r.signal("u", "chat", "reader.progress", "activity:3", r.now(), {"book_id": "db"})
                r.discovery.scan("u")
            assert not r.rows("SELECT * FROM schedule_runs")
            store.schedules.control("u", "chat", rid, 1, "pause")
        store.register_conversation("other", "u")
        with pytest.raises(LookupError):
            store.schedules.get_schedule(user_id="u", conversation_id="other", id=rid)
        with pytest.raises(ValueError, match="USER_LOCKED"):
            invoke(seed(store), "schedule_edit", id=rid, pause=False)
        current = SupportSession(r, "u", "chat", r.state("u")["policy_epoch"])
        invoke(
            current,
            "user_inbox_write",
            name="test.txt",
            summary="draft",
            content="ok",
            expires_at=END,
        )
        assert store.for_you.overview("u", "chat")["materials"][0]["name"] == "test.txt"
        with pytest.raises(ValueError, match="用户明确委托"):
            invoke(
                current,
                "user_inbox_write",
                kind="followup",
                title="Guess",
                next_step="Look",
            )
        r.cancel("u")
        with pytest.raises(ValueError, match="POLICY_CHANGED"):
            current.commit()
        assert not r.rows("PRAGMA table_info(support_artifacts)")
        assert len(r.rows("SELECT * FROM user_materials")) == 1
        assert not r.rows("SELECT * FROM user_followups")


def test_inbox_changes_only_on_publication_or_user_control(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        configure(store)
        r = store.support
        receipt = store.append(
            EventInput(
                producer_event_id="learn",
                device_id="reader",
                conversation_id="chat",
                layer="conversation",
                type="user.message",
                payload={"text": "Help me learn"},
            )
        )
        assert store.for_you.overview("u", "chat") == {"materials": [], "focuses": []}

        publish = SupportSession(r, "u", "chat", r.state("u")["policy_epoch"])
        sent = invoke(
            publish,
            "user_inbox_write",
            kind="followup",
            evidence_ref="event:" + receipt.event.event_id,
            title="Reading",
            next_step="Chapter 1",
        )
        mid = invoke(
            publish,
            "user_inbox_write",
            name="notes.txt",
            summary="Notes",
            content="Hello",
            expires_at=(NOW + timedelta(hours=1)).isoformat(),
        )["id"]
        with store._transaction():
            publish.commit()
        initial = store.for_you.overview("u", "chat")
        r.cancel("u")
        assert store.for_you.overview("u", "chat") == initial
        edit = SupportSession(r, "u", "chat", r.state("u")["policy_epoch"])
        invoke(edit, "user_inbox_edit", id=sent["id"], expected_version=1, next_step="Chapter 2")
        with store._transaction():
            edit.commit()
        (card,) = store.for_you.overview("u", "chat")["focuses"]
        assert card == {**initial["focuses"][0], "next_step": "Chapter 2", "version": 2}

        store.for_you.change_followup("u", "chat", sent["id"], 2, "pause")
        assert store.for_you.entry("u", "chat", sent["id"])["status"] == "paused"
        assert store.for_you.entry("u", "chat", mid)["content"] == "Hello"
        now += timedelta(hours=2)
        assert not store.for_you.overview("u", "chat")["materials"]
        assert store.for_you.overview("u", "chat")["focuses"][0]["status"] == "paused"


def test_dst() -> None:
    zone = ZoneInfo("America/New_York")

    def slots(day: datetime, t: str) -> list[datetime]:
        on = Daily(kind="daily", local_time=t, weekdays=[7])
        return daily_slots(on, day, day + timedelta(days=1), zone)

    assert not slots(datetime(2026, 3, 8, tzinfo=UTC), "02:30")
    assert slots(datetime(2026, 11, 1, tzinfo=UTC), "01:30") == [
        datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    ]


def test_no_chat_timer_restart_and_schedule(tmp_path: Path) -> None:
    now = NOW
    path = tmp_path / "db"
    with SQLiteStore(path, clock=lambda: now) as store:
        configure(store)
        stage = seed(store)
        due = NOW + timedelta(minutes=5)
        schedule(stage, trigger_at=due.isoformat())
        store.schedules.create_schedule(
            user_id="u", conversation_id="chat", title="Exam", trigger_at=due
        )
        with store._transaction():
            stage.commit()
            store.support.bump("u", "runs")
    now = due + timedelta(minutes=1)
    with SQLiteStore(path, clock=lambda: now) as store:
        configure(store)
        r = store.support
        assert r.count("u", "runs") == 1
        assert store.schedules.dispatch_due_schedules() == 2
        with store._transaction():
            r.discovery.scan("u")
            r.discovery.scan("u")
        assert len(r.rows("SELECT * FROM schedule_runs")) == 2
        assert not r.one("SELECT 1 FROM support_signals WHERE signal='schedule.due'")
        assert len(r.rows("SELECT * FROM support_candidates WHERE kind='schedule'")) == 1
        assert not store.list_events("conversation", user_id="u")
        with pytest.raises(EventError):
            store.append(
                EventInput(
                    device_id="purin:internal:schedule:fake",
                    producer_event_id="fake",
                    layer="notification",
                    type="schedule.due",
                    conversation_id="chat",
                    occurred_at=now,
                )
            )


def test_admin_calendar_replaces_support_page(tmp_path: Path) -> None:
    from aiohttp.test_utils import TestClient, TestServer
    from bs4 import BeautifulSoup

    from purin.config.models import HTTPAdminSettings, HTTPSettings
    from purin.interfaces.http import HTTPInterface

    async def scenario(store: SQLiteStore, rid: str) -> None:
        password = "local-support-test"
        vault = MemoryVault(tmp_path / "support-memory", timezone="Asia/Shanghai")
        vault.initialize()
        vault.initialize_support_plan()
        vault.resolve("support/plan.md").write_text(
            "# 支援计划\n\n- **复查开发板**\n\n<script>unsafe()</script>", encoding="utf-8"
        )
        interface = HTTPInterface(
            HTTPSettings(enabled=True, admin=HTTPAdminSettings(enabled=True)),
            EventGateway(store),
            environ={"PURIN_ADMIN_PASSWORD": password},
            memory_vaults={"u": vault},
            base_dir=tmp_path,
        )
        async with TestClient(TestServer(interface.create_app())) as client:
            headers = {
                "X-Forwarded-Proto": "https",
                "Origin": str(client.make_url("/").origin().with_scheme("https")),
            }
            login = await client.post(
                "/admin/login", headers=headers, data={"password": password}, allow_redirects=False
            )
            headers["Cookie"] = "__Host-purin-admin=" + login.cookies["__Host-purin-admin"].value
            page = await client.get("/admin/support", headers=headers)
            assert page.status == 404
            timers = await client.get("/admin/dispatch?kind=notify_agent", headers=headers)
            html = BeautifulSoup(await timers.text(), "html.parser")
            assert "每天 19:00" in html.text and "生活支援" not in html.text
            assert not html.select('a[href*="/admin/support"], a[href*="kind=support"]')
            agents = await client.get("/admin/agents", headers=headers)
            workbench = BeautifulSoup(await agents.text(), "html.parser")
            browser = workbench.select_one("#agent-browser")
            assert browser is not None and browser["data-mode"] == "proactive"
            assert workbench.select_one('link[href="/admin/static/agent-flow.css"]')
            csrf = html.select_one("input[name=csrf]")
            assert csrf is not None
            token = csrf["value"]
            for version, op in enumerate(("pause", "resume"), 1):
                response = await client.post(
                    "/admin/dispatch?conversation=chat",
                    headers=headers,
                    allow_redirects=False,
                    data={"csrf": token, "op": op, "id": rid, "revision": str(version)},
                )
                assert response.status == 303, await response.text()
                assert store.schedules.get_schedule(
                    user_id="u", conversation_id="chat", id=rid
                ).status == ("paused" if op == "pause" else "scheduled")
            retired = await client.post(
                "/admin/support?user=u", headers=headers, data={"csrf": token, "op": "pause"}
            )
            assert retired.status == 404 and store.support.active("u")
            assert not store.list_events("notification", user_id="u")

    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        configure(store)
        stage = seed(store)
        rid = schedule(stage, daily_time="19:00")
        with store._transaction():
            stage.commit()
        asyncio.run(scenario(store, rid))


def test_failed_decision_keeps_delivered_material_without_retry(tmp_path: Path) -> None:
    class Broken:
        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            if isinstance(context.messages[-1], ToolResultMessage):
                assert not context.messages[-1].is_error
                raise RuntimeError("model failed")
            yield call(
                "user_inbox_write",
                name="study.md",
                summary="Study",
                content="Private draft",
            )

    now = datetime(2026, 12, 16, 21, 59, 55, tzinfo=UTC)
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        configure(store)
        store.sessions.acquire_scheduler("a")
        r = store.support
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        worker = SupportWorker(store, {"u": vault}, Broken())
        r.signal("u", "chat", "reader.progress", "activity:1", r.now())
        now += timedelta(hours=4)
        store.sessions.acquire_scheduler("a")
        asyncio.run(worker.scan("u"))
        with pytest.raises(RuntimeError, match="model failed"):
            asyncio.run(worker.work("u"))
        assert r.fetch("SELECT name FROM user_materials")[0] == "study.md"
        assert r.fetch("SELECT status FROM agent_runs WHERE agent='support'")[0] == "failed"
        assert r.fetch("SELECT attempts FROM support_candidates WHERE state='failed'")[0] == 1
        assert r.count("u", "runs") == 1


@pytest.mark.parametrize(("allow_web", "web_enabled"), [(True, True), (False, True), (True, False)])
def test_live_service_discovers_without_chat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, allow_web: bool, web_enabled: bool
) -> None:
    from purin.application.agent_architecture import AgentArchitecture
    from purin.application.models import ModelSet
    from purin.application.service import ConversationService
    from purin.config.models import AppConfig

    monkeypatch.setenv("PURIN_ADMIN_PASSWORD", "local-test-admin-password")
    cfg = AppConfig.model_validate(
        {
            "interfaces": {"http": {"enabled": True, "port": 0, "admin": {"enabled": True}}},
            "tools": {"cwd": ".", "web": {"enabled": web_enabled}},
            "events": {
                "memory": {"user_dirs": {"u": "memory"}},
                "support_agent": {
                    "enabled": True,
                    "mode": "prepare_only",
                    "poll_interval": 0.05,
                    "allow_perception": True,
                    "allow_web": allow_web,
                },
                "perception_agent": {"enabled": False},
                "perception": {
                    "audio": {"storage_path": "audio"},
                    "image": {"storage_path": "images"},
                },
            },
        }
    )

    class Offline:
        def __init__(self) -> None:
            self.calls: list[AgentContext] = []

        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            self.calls.append(context)
            yield AssistantMessage("No action needed")

    async def run() -> None:
        now = datetime(2026, 12, 16, 21, 59, 55, tzinfo=UTC)
        main, support = Offline(), Offline()
        with SQLiteStore(
            tmp_path / "db", clock=lambda: now, records_storage_path=tmp_path / "records"
        ) as store:
            store.register_conversation("chat", "u")
            store.schedules.create_schedule(
                user_id="u",
                conversation_id="chat",
                title="Tomorrow",
                trigger_at=now + timedelta(hours=20),
            )
            service = ConversationService(
                cfg, ModelSet(main, {}, support_model=support), store, base_dir=tmp_path
            )
            await service.start(listen=False)
            try:
                await asyncio.sleep(0.12)
                assert not support.calls
                assert not store.support.rows("SELECT * FROM support_candidates")
                now += timedelta(seconds=10)
                store.support.db.execute("UPDATE support_state SET coverage=coverage-14400")
                store.support.signal(
                    "u", "chat", "reader.progress", "activity:1", store.support.now()
                )
                store.support.db.execute(
                    "UPDATE support_signals SET known=known-60,occurred=occurred-60"
                )
                assert service.scheduler.support_worker is not None
                service.scheduler.support_worker.wakeup("u")
                for _ in range(300):
                    if store.support.one(
                        "SELECT 1 FROM support_candidates WHERE state='completed'"
                    ):
                        break
                    await asyncio.sleep(0.01)
                else:
                    pytest.fail("No support decision committed")
                health = service.scheduler.health()["support"]
                assert isinstance(health, dict) and health["last_run_at"]
                assert len(support.calls) == 1
                initial = support.calls[0].messages[0]
                assert isinstance(initial, UserMessage)
                assert "Tomorrow" not in initial.text and "自主发现" in initial.text
                tools = {t.name for t in support.calls[0].tools}
                expected = {
                    "event_query",
                    "user_inbox_read",
                    "user_inbox_write",
                    "user_inbox_edit",
                    "time_query",
                    "schedule_read",
                    "schedule_write",
                    "schedule_edit",
                    "memory_read",
                    "memory_write",
                    "memory_edit",
                }
                if allow_web and web_enabled:
                    expected.update({"web_search", "web_fetch"})
                assert tools == expected
                assert not main.calls
                assert not store.list_events("notification", user_id="u")
                assert not store.list_events("conversation", user_id="u")
                assert store.support.count("u", "requests") == 1
                assert store.support.count("u", "input_tokens") > 0
                info = await AgentArchitecture(service).inspect(
                    "support", request_id=None, conversation="chat"
                )
                assert info["kind"] == "support"
                assert {t["name"] for t in info["tools"]} == tools
            finally:
                await service.aclose()

    asyncio.run(run())


def test_stale_timers_and_observation(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        configure(store)
        r = store.support
        stage = seed(store)
        schedule(stage, daily_time="18:01")
        with store._transaction():
            stage.commit()
            now += timedelta(minutes=11)
        assert store.schedules.dispatch_due_schedules() == 1
        assert not r.rows("SELECT * FROM support_candidates")
        assert r.fetch("SELECT outcome FROM schedule_runs")[0] == "stale"
        assert not r.count("u", "requests")
        assert r.fetch("SELECT n FROM support_daily_stats WHERE metric='stale'")[0] == 1
        r.configure(
            SupportAgentSettings(enabled=True, mode="observe", allow_perception=True), {"u"}
        )
        now = NOW + timedelta(days=1, minutes=1)
        assert store.schedules.dispatch_due_schedules() == 1
        assert r.fetch("SELECT outcome FROM schedule_runs ORDER BY created DESC")[0] == "observed"
        assert not r.rows("SELECT * FROM support_candidates")
        r.configure(SupportAgentSettings(enabled=False), {"u"})
        r.signal("u", "chat", "reader.progress", "activity:disabled", r.now())
        assert not r.rows("SELECT * FROM support_signals")


def test_preserve_human_edit_and_retry(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        configure(store)
        store.sessions.acquire_scheduler("a")
        r = store.support
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        worker = SupportWorker(store, {"u": vault}, None)
        stage = seed(store)
        with store._transaction():
            stage.commit()
        path = "support/plan.md"
        vault.initialize_support_plan()
        original = vault.read_text(path)
        plan = "# 支援计划\n\n继续阅读"
        r.stage_markdown("u", path, plan, content_hash(original))
        vault.resolve(path).write_text("My change", encoding="utf-8")
        asyncio.run(worker.publish("u", None))
        assert vault.read_text(path) == "My change"
        assert r.fetch("SELECT error FROM support_publications WHERE path=?", path)[0]
        vault.resolve(path).write_text(original, encoding="utf-8")
        r.db.execute("UPDATE support_publications SET error=NULL WHERE path=?", (path,))
        asyncio.run(worker.publish("u", None))
        assert vault.read_text(path) == plan
        r.cancel("u")
        asyncio.run(worker.publish("u", None))
        assert vault.read_text(path) == plan
        assert not r.fetch("SELECT error FROM support_publications WHERE path=?", path)[0]


def test_timer_is_revalidated_at_commit(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        configure(store)
        stage = seed(store)
        info = invoke(
            stage,
            "schedule_write",
            title="Help?",
            trigger_at=(now + timedelta(minutes=5)).isoformat(),
        )
        assert info["item"]["trigger_at"] and info["staged"]
        assert not store.support.rows("SELECT 1 FROM schedules")
        now += timedelta(minutes=5)
        with pytest.raises(ValueError, match="PAST_SLOT"), store._transaction():
            stage.commit()
        assert not store.support.rows("SELECT 1 FROM schedules")
        assert not store.support.rows("PRAGMA table_info(support_focus)")


def test_trigger_control_is_staged_and_versioned(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        configure(store)
        stage = seed(store)
        rid = schedule(stage, daily_time="19:00")
        with store._transaction():
            stage.commit()

        for version, pause in enumerate((True, False), 1):
            current = seed(store)
            with pytest.raises(ValueError, match="VERSION_CONFLICT"):
                invoke(current, "schedule_edit", id=rid, pause=pause, expected_version=version + 1)
            result = invoke(current, "schedule_edit", id=rid, pause=pause, expected_version=version)
            assert result["staged"]
            assert (
                store.schedules.get_schedule(user_id="u", conversation_id="chat", id=rid).revision
                == version
            )
            details = invoke(current, "schedule_read", id=rid)
            assert details["item"]["status"] == ("paused" if pause else "scheduled")
            with store._transaction():
                current.commit()
            assert (
                store.schedules.get_schedule(user_id="u", conversation_id="chat", id=rid).revision
                == version + 1
            )


def test_support_filters_unapproved_tools_from_custom_factories(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        configure(store, allow_web=False)
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        worker = SupportWorker(store, {"u": vault}, None)
        stage = SupportSession(store.support, "u", "chat", store.support.state("u")["policy_epoch"])
        blocked = {
            "support_message",
            "support_artifact_read",
            "user_message",
            "device_notify",
            "device_statuses",
            "schedule_write",
            "schedule_edit",
            "ConnectorList",
            "Mcp",
            "web_search",
            "web_fetch",
            "exec",
        }
        stub = user_message_tool(store, "chat", lambda: None)
        worker.tool_factory = lambda *_: tuple(replace(stub, name=name) for name in blocked)
        tools = worker.tools(stage)
        assert blocked & {t.name for t in tools} == {"schedule_write", "schedule_edit"}
        assert not any(t.execute is stub.execute for t in tools)
        assert sum(t.name == "schedule_write" for t in tools) == 1


def test_support_memory_tools_are_scoped(tmp_path: Path) -> None:
    async def scenario() -> None:
        now = datetime(2026, 12, 16, 21, 59, 55, tzinfo=UTC)
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        for rel, body in (
            ("note/projects/moonhart.md", "# Moonhart\nGodot demo"),
            ("blackboard/shared.md", "# Board\nSummary"),
        ):
            target = vault.resolve(rel)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(body, encoding="utf-8")

        with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
            configure(store)
            worker = SupportWorker(store, {"u": vault}, None)
            stage = SupportSession(
                store.support, "u", "chat", store.support.state("u")["policy_epoch"]
            )
            snapshot = "# 支援计划\n- 周末复盘\ntoken=hidden-value"
            by_name = {t.name: t for t in worker.tools(stage, snapshot)}
            assert set(by_name) == {
                "event_query",
                "memory_read",
                "memory_write",
                "memory_edit",
                "schedule_read",
                "schedule_write",
                "schedule_edit",
                "user_inbox_read",
                "user_inbox_write",
                "user_inbox_edit",
            }
            ctx = ToolContext("call", 1, "run")
            read_tool = by_name["memory_read"]
            # Full memory_read supports root list, directory trailing '/', search, and blackboard
            root_res = await read_tool.execute(read_tool.parameters.model_validate({}), ctx)
            note_res = await read_tool.execute(
                read_tool.parameters.model_validate({"action": "list", "path": "note/"}), ctx
            )
            board_res = await read_tool.execute(
                read_tool.parameters.model_validate({"path": "blackboard/shared.md"}), ctx
            )
            search_res = await read_tool.execute(
                read_tool.parameters.model_validate({"action": "search", "query": "Godot"}), ctx
            )
            assert not root_res.is_error and not note_res.is_error
            assert not board_res.is_error and "Summary" in json.loads(board_res.content)["content"]
            assert not search_res.is_error and len(json.loads(search_res.content)) == 1

            # An accidental re-read uses the redacted startup snapshot, never a disk lookup.
            plan_res = await read_tool.execute(
                read_tool.parameters.model_validate({"path": "support/plan.md", "start_line": 2}),
                ctx,
            )
            assert not plan_res.is_error
            assert json.loads(plan_res.content)["content"] == "2: - 周末复盘\n3: [敏感信息已隐藏]\n"
            priv = await read_tool.execute(
                read_tool.parameters.model_validate({"path": "support/focus.md"}), ctx
            )
            assert priv.is_error and "Private support memory" in priv.content
            write = by_name["memory_write"]
            edit = by_name["memory_edit"]
            board = vault.resolve("blackboard/shared.md")
            before = board.read_bytes()
            for path in (
                "about-user/profile.md",
                "blackboard/shared.md",
                "support/focus.md",
                "support/history/a.md",
                "note/../support/other.md",
                "note/bad.txt",
            ):
                args = write.parameters.model_validate({"path": path, "content": "new"})
                assert (await write.execute(args, ctx)).is_error
                args = edit.parameters.model_validate(
                    {"path": path, "edits": [{"old_text": "Summary", "new_text": "new"}]}
                )
                assert (await edit.execute(args, ctx)).is_error
            assert board.read_bytes() == before
            assert not stage.pending and not stage.saved

    asyncio.run(scenario())


def test_support_edits_plan_and_notes_from_the_latest_saved_version(tmp_path: Path) -> None:
    async def scenario() -> None:
        vault = MemoryVault(tmp_path / "memory")
        vault.initialize()
        vault.initialize_support_plan()
        path = "support/plan.md"
        note = "note/esp32.md"
        original = "# 支援计划\n- 周二核对串口\n- 周三查资料\n"
        vault.resolve(path).write_bytes(original.encode())
        with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
            configure(store)
            stage = seed(store)
            worker = SupportWorker(store, {"u": vault}, None)
            tools = {t.name: t for t in worker.tools(stage, original)}

            async def invoke_tool(name: str, **kw: Any) -> ToolResult:
                tool = tools[name]
                return await tool.execute(tool.parameters.model_validate(kw), ToolContext("t", 1))

            async def edit(target: str, *pairs: tuple[str, str]) -> ToolResult:
                return await invoke_tool(
                    "memory_edit",
                    path=target,
                    edits=[{"old_text": old, "new_text": new} for old, new in pairs],
                )

            assert (await edit(note, ("串口", "USB"))).is_error
            assert not vault.resolve(note).exists()
            assert (await edit(path, ("周", "星期"))).is_error
            assert (await edit(path, ("周二", "周一"), ("不存在", "新"))).is_error
            assert (await edit(path, ("周二", "周一"), ("周二核对", "核对"))).is_error
            assert (await edit(path, ("周二", "token=hidden-value"))).is_error
            assert (await edit(path, (original, ""))).is_error
            assert vault.read_text(path) == original and not stage.saved

            result = await edit(path, ("周二", "周一"), ("- 周三查资料\n", ""))
            assert not result.is_error and json.loads(result.content)["saved"]
            assert stage.saved and not stage.pending
            assert vault.read_text(path) == "# 支援计划\n- 周一核对串口\n"
            assert not (await edit(path, ("周一", "周四"))).is_error
            read = await invoke_tool("memory_read", path=path)
            assert "周四核对串口" in json.loads(read.content)["content"]
            write = await invoke_tool("memory_write", path=path, content="# 支援计划\n- 阅读")
            assert not write.is_error and not (await edit(path, ("阅读", "复盘"))).is_error
            assert vault.read_text(path) == "# 支援计划\n- 复盘"

            created = await invoke_tool("memory_write", path=note, content="# 串口\n待查")
            assert not created.is_error
            assert not (await edit(note, ("待查", "已查"))).is_error
            assert vault.read_text(note) == "# 串口\n已查"
            vault.resolve(path).write_bytes("# 手动更新\n- 复盘".encode())
            assert (await edit(path, ("复盘", "阅读"))).is_error
            assert vault.read_text(path) == "# 手动更新\n- 复盘"
            store.support.cancel("u")
            assert (await edit(note, ("已查", "再查"))).is_error
            assert vault.read_text(note) == "# 串口\n已查"

    asyncio.run(scenario())


def test_support_receives_legacy_question_and_schedule_results(tmp_path: Path) -> None:
    class Reviewer:
        seen_receipts = ""

        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            tools = {t.name for t in context.tools}
            assert not {"user_message", "device_notify", "support_trigger"} & tools
            assert isinstance(context.messages[0], UserMessage)
            self.seen_receipts = context.messages[0].text
            yield AssistantMessage("已收到回执。")

    async def scenario() -> None:
        now = NOW
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
            configure(store)
            store.sessions.acquire_scheduler("a")
            # Simulate outstanding requests issued before support lost direct contact tools.
            with store.agent_runs.track("u", "support", "review", batch_key="legacy") as run:
                question = store.questions.create(
                    user_id="u",
                    conversation_id="chat",
                    run_id=run.tool_run_id,
                    call_id="ask",
                    title="确认方向",
                    question="需要先准备材料吗？",
                    options=["需要", "暂不"],
                )
                store.schedules.schedule_notification(
                    user_id="u",
                    conversation_id="chat",
                    notify_at=now + timedelta(seconds=1),
                    title="复习",
                    body="复习事务",
                    targets=("reader",),
                    expires_at=None,
                    files=[],
                    request_key="plan",
                    fingerprint="legacy",
                    tool_run_id=run.tool_run_id,
                    tool_call_id="plan",
                )
            now += timedelta(seconds=1)
            assert (
                store.schedules.dispatch_due_schedules(notification_targets=lambda *_: ("reader",))
                == 1
            )
            store.questions.answer(
                user_id="u",
                conversation_id="chat",
                id=question.id,
                device_id="reader",
                selected_options=["需要"],
                answer_text="",
            )
            reviewer = Reviewer()
            worker = SupportWorker(store, {"u": vault}, reviewer)
            await worker.scan("u")
            await worker.work("u")
            assert "question.answered" in reviewer.seen_receipts
            assert "device_notification.result" in reviewer.seen_receipts
            assert not store.list_events("notification", user_id="u")

    asyncio.run(scenario())


def test_no_auto_wake_on_startup_dialogue_or_board(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        configure(store)
        r = store.support
        store.sessions.acquire_scheduler("a")
        store.schedules.create_schedule(
            user_id="u",
            conversation_id="chat",
            title="Check",
            trigger_at=now + timedelta(days=1),
        )
        r.signal("u", "chat", "conversation.settled", "event:e1", r.now())
        with store._transaction():
            store._connection.execute(
                "INSERT INTO agent_runs(id,user_id,agent,channel,started_at) "
                "VALUES(1,'u','perception','activity','2026-12-16T10:00:00Z')"
            )
            store._connection.execute(
                "INSERT INTO perception_daily_publications VALUES('u',1,'{}')"
            )
        store.perception_agent.finish_publication("u", 1, "a")
        with store._transaction():
            r.discovery.scan("u")
        assert not r.rows("SELECT * FROM support_signals WHERE signal='board.published'")
        assert not r.rows("SELECT * FROM support_candidates")

        # New evidence waits for the four-hour discovery interval.
        now += timedelta(hours=3)
        with store._transaction():
            r.discovery.scan("u")
        assert not r.rows("SELECT * FROM support_candidates")

        now += timedelta(hours=1)
        with store._transaction():
            r.discovery.scan("u")
        candidates = r.rows("SELECT kind FROM support_candidates")
        assert [row["kind"] for row in candidates] == ["discovery"]


def test_daily_counts_are_statistics_only(tmp_path: Path) -> None:
    class Planner:
        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            if isinstance(context.messages[-1], ToolResultMessage):
                assert not context.messages[-1].is_error
                yield AssistantMessage("Scheduled")
            else:
                yield call(
                    "schedule_write",
                    title="Check this",
                    recipient="main",
                    trigger_at=(NOW + timedelta(minutes=1)).isoformat(),
                )

    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        legacy = dict(
            max_runs_per_day=12,
            max_model_requests_per_day=96,
            max_input_tokens_per_day=1,
            max_contacts_per_day=2,
            max_main_wakes_per_day=6,
        )
        configure(store, **legacy)
        store.sessions.acquire_scheduler("a")
        r = store.support
        assert not legacy.keys() & r.cfg.model_dump().keys()
        r.db.execute("UPDATE support_state SET blocked='daily_budget' WHERE user_id='u'")
        r.configure(r.cfg, {"u"})
        assert r.state("u")["blocked"] is None
        for metric, n in [
            ("runs", 12),
            ("requests", 96),
            ("input_tokens", 9999999),
            ("contacts", 2),
            ("main_wakes", 6),
        ]:
            r.bump("u", metric, n=n)
        vault = MemoryVault(tmp_path / "memory")
        vault.initialize()
        worker = SupportWorker(store, {"u": vault}, Planner())
        batch = r.enqueue("u", "chat", "discovery", "recent", r.now(), r.now() + 600)
        asyncio.run(worker.work("u"))
        assert r.fetch("SELECT state FROM support_candidates WHERE id=?", batch)[0] == "completed"
        now += timedelta(minutes=1)
        assert store.schedules.dispatch_due_schedules() == 1
        assert r.count("u", "runs") == 13 and r.count("u", "requests") == 98
        assert r.count("u", "main_wakes") == 7
        assert r.count("u", "input_tokens") > 9999999
        assert worker.health()["blocked_reason"] is None
        assert len(store.list_events("notification", user_id="u")) == 1
