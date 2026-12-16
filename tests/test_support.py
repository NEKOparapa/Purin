"""Support runs use real scheduler, vault, schema and tools with deterministic offline models."""

import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from purin.agent import (
    AgentContext,
    AgentRunner,
    AssistantMessage,
    ModelEvent,
    ToolCall,
    ToolContext,
    ToolResultMessage,
)
from purin.agent.tools.support import SupportSession, main_support_tools
from purin.config.models import SupportAgentSettings
from purin.events.core.support import Daily, Rule, daily_slots
from purin.events.core.types import Device, EventError, EventInput
from purin.events.ingress.gateway import EventGateway
from purin.events.runtime.scheduler import RunScheduler
from purin.events.runtime.support_worker import SupportWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault

NOW = datetime(2026, 12, 16, 10, tzinfo=UTC)
END = (NOW + timedelta(days=3)).isoformat()


def call(name: str, /, **kw: Any) -> AssistantMessage:
    return AssistantMessage(
        tool_calls=(ToolCall("tool_" + name, name, kw),), finish_reason="tool_calls"
    )


class Script:
    def __init__(self, ref: str) -> None:
        self.ref = ref
        self.step = 0
        self.fid = ""
        self.art = ""
        self.sid = ""
        self.rid = ""

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        assert not {"device_messaging", "quick_reply", "schedule_write", "exec", "memory_write"} & {
            t.name for t in context.tools
        }
        self.step += 1
        last = context.messages[-1]
        data = {}
        if isinstance(last, ToolResultMessage):
            assert not last.is_error, last.content
            data = json.loads(last.content)
        match self.step:
            case 1:
                yield call(
                    "support_focus",
                    op="create",
                    goal="Learn",
                    next_step="Practice",
                    stop_when="Done",
                    basis="user_stated",
                    evidence_refs=[self.ref],
                )
            case 2:
                self.fid = data["focus_id"]
                yield call(
                    "trigger_preview",
                    spec=dict(
                        schema_version=1,
                        focus_id=self.fid,
                        question="Prepare exercise?",
                        on=dict(
                            kind="event",
                            signal="reader.progress",
                            where=dict(book_id="db-01", at_end=True),
                        ),
                        guards=[],
                        cooldown_s=900,
                        grace_s=1800,
                        expires_at=END,
                    ),
                )
            case 3:
                yield call(
                    "trigger_apply",
                    preview_token=data["preview_token"],
                    change_reason="Learn",
                    evidence_refs=[self.ref],
                )
            case 4:
                self.rid = data["rule_id"]
                yield AssistantMessage("Waiting for book")
            case 5:
                yield call(
                    "support_prepare",
                    focus_id=self.fid,
                    name="quiz.md",
                    content="Test transaction",
                    summary="quiz",
                    expires_at=END,
                )
            case 6:
                self.art = data["artifact_id"]
                yield call(
                    "support_handoff",
                    focus_id=self.fid,
                    topic="quiz",
                    background="book",
                    prepared="quiz",
                    suggestion="try?",
                    evidence_refs=[self.ref],
                    artifact_ids=[self.art],
                    wake_policy="when_idle",
                    expires_at=END,
                )
            case 7:
                self.sid = data["support_id"]
                yield AssistantMessage("Prepared")
            case _:
                yield AssistantMessage("skip")


class Main:
    def __init__(self, sid: str):
        self.sid = sid

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        last = context.messages[-1]
        if isinstance(last, ToolResultMessage):
            assert not last.is_error, last.content
            yield AssistantMessage("Try an exercise?")
        else:
            assert "quiz.md" in last.text
            yield call("support_feedback", support_id=self.sid, result="selected", summary="offer")


def configure(store: SQLiteStore, **kw: Any) -> EventGateway:
    store.register_device(Device(device_id="reader", user_id="u"))
    store.register_conversation("chat", "u")
    store.support.configure(
        SupportAgentSettings(
            enabled=True, mode="proactive", merge_seconds=0, allow_perception=True, **kw
        ),
        {"u"},
    )
    return EventGateway(store)


def test_scripted_support_and_main(tmp_path: Path) -> None:
    async def scenario() -> None:
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
            gateway = configure(store)
            store.sessions.acquire_scheduler("a")
            reply = await gateway.conversation.connect("reader", "chat").send(
                "Help me learn", occurred_at=NOW
            )
            job = store.sessions.claim_next()
            assert job
            assert store.sessions.finish_reply_attempt(
                job.job_id,
                messages=(*store.sessions.get_run_messages(job.job_id), AssistantMessage("OK")),
                response="OK",
            )
            script = Script("event:" + reply.event.event_id)
            worker = SupportWorker(store, {"u": vault}, script, gateway.wakeup)
            await worker.scan("u")
            await worker.work("u")
            assert script.rid
            reader = gateway.perception.connect("reader", conversation_id="chat")
            await reader.observe(
                "reader.progress",
                {"book_id": "db-01", "at_end": True, "format": "agent"},
                occurred_at=NOW,
            )
            await worker.scan("u")
            await worker.work("u")
            assert script.sid
            await worker.scan("u")
            await worker.scan("u")
            events = store.list_events("notification", user_id="u")
            assert len(events) == 1 and events[0].type == "support.handoff"
            assert (
                store._connection.execute("SELECT count(*) FROM user_notifications").fetchone()[0]
                == 0
            )
            assert "quiz" in vault.read_text("support/history/2026-12-16.md")
            store.sessions.release_scheduler("a")
            relay = store.support.handoffs
            with pytest.raises(LookupError):
                relay.artifact("u", "chat", script.sid, script.art)
            tools = main_support_tools(store.support, "u", "chat")
            runner = AgentRunner(Main(script.sid), tools=tools)
            async with RunScheduler(gateway, lambda _: runner, poll_interval=0.01):
                for _ in range(100):
                    if store.support.count("u", "contacts"):
                        break
                    await asyncio.sleep(0.015)
                jobs = store.sessions.list_jobs()
                assert store.support.count("u", "contacts") == 1, jobs
            assert store.outputs.list_outputs()[-1].text == "Try an exercise?"
            assert relay.artifact("u", "chat", script.sid, script.art).data == b"Test transaction"
            with pytest.raises(LookupError):
                relay.artifact("other", "chat", script.sid, script.art)
            store.sessions.acquire_scheduler("b")
            await gateway.conversation.connect("reader", "chat").send("Stop", occurred_at=NOW)
            job = store.sessions.claim_next()
            assert job
            feedback = next(t for t in tools if t.name == "support_feedback")
            result = await feedback.execute(
                feedback.parameters.model_validate(
                    dict(result="stopped", summary="user stopped", support_id=script.sid)
                ),
                ToolContext("a", 1, job.job_id),
            )
            assert not result.is_error, result.content
            assert not store.support.available(store.support.focus("u", "chat", script.fid))
            with pytest.raises(ValueError):
                relay.artifact("u", "chat", script.sid, script.art)

    asyncio.run(scenario())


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
        assert r.fetch("PRAGMA user_version")[0] == 58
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


def seed(store: SQLiteStore) -> tuple[SupportSession, str]:
    r = store.support
    stage = SupportSession(r, "u", "chat", "test", r.state("u")["policy_epoch"])
    r.signal("u", "chat", "reader.progress", "activity:1", r.now(), {"book_id": "db"})
    result = invoke(
        stage,
        "support_focus",
        op="create",
        goal="Reading",
        next_step="Read",
        stop_when="Done",
        evidence_refs=["activity:1"],
    )
    return stage, result["focus_id"]


def invoke(stage: SupportSession, name: str, /, **kw: Any) -> Any:
    t = next(t for t in stage.tools() if t.name == name)
    result = asyncio.run(t.execute(t.parameters.model_validate(kw), ToolContext("call", 1, "run")))
    if result.is_error:
        raise ValueError(result.content)
    return json.loads(result.content)


def trigger(stage: SupportSession, fid: str, on: dict[str, Any], **kw: Any) -> str:
    args = dict(
        schema_version=1,
        focus_id=fid,
        question="What next?",
        on=on,
        guards=[],
        cooldown_s=900,
        grace_s=3600,
        expires_at=END,
    )
    info = invoke(stage, "trigger_preview", spec=args, **kw)
    return invoke(
        stage,
        "trigger_apply",
        preview_token=info["preview_token"],
        change_reason="test",
        evidence_refs=["activity:1"],
    )["rule_id"]


def test_stage_policy_and_scope(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        configure(store)
        r = store.support
        stage, fid = seed(store)
        assert not r.rows("SELECT * FROM support_focus")
        on = dict(kind="event", signal="reader.progress", where={"book_id": "db"})
        rid = trigger(stage, fid, on)
        with pytest.raises(ValueError, match="DUPLICATE"):
            trigger(stage, fid, on)
        with pytest.raises(ValueError, match="VERSION_CONFLICT"):
            trigger(stage, fid, on, expected_version=3)
        with pytest.raises(ValueError, match="SOURCE_DISABLED"):
            trigger(stage, fid, dict(kind="event", signal="mobile.location", where={}))
        with pytest.raises(ValueError):
            invoke(
                stage,
                "trigger_apply",
                preview_token="fake",
                change_reason="why",
                evidence_refs=["activity:1"],
            )
        with store._transaction():
            stage.commit()
            r.rules.scan("u")
            assert not r.rows("SELECT * FROM support_hits")
            r.signal("u", "other", "reader.progress", "activity:2", r.now(), {"book_id": "db"})
            for _ in range(2):
                r.signal("u", "chat", "reader.progress", "activity:3", r.now(), {"book_id": "db"})
                r.rules.scan("u")
            assert len(r.rows("SELECT * FROM support_hits")) == 1
            r.rules.control("u", "chat", rid, 1, "paused", "user", "stop")
        with pytest.raises(LookupError):
            r.rules.current("u", "other", rid)
        spec = Rule.model_validate_json(r.rules.current("u", "chat", rid)["spec"])
        with pytest.raises(ValueError, match="USER_LOCKED"):
            r.rules.preview("u", "chat", spec, rid, 1)
        current = SupportSession(r, "u", "chat", "new", r.state("u")["policy_epoch"])
        invoke(
            current,
            "support_prepare",
            focus_id=fid,
            name="test.txt",
            summary="draft",
            content="ok",
            expires_at=END,
        )
        r.change_focus("u", fid, "paused", "user")
        with pytest.raises(ValueError, match="POLICY_CHANGED"):
            current.commit()
        assert not r.rows("SELECT * FROM support_artifacts")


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
        stage, fid = seed(store)
        due = NOW + timedelta(minutes=5)
        trigger(stage, fid, dict(kind="at", at=due.isoformat()))
        entry = store.schedules.create_schedule(
            user_id="u", conversation_id="chat", title="Exam", trigger_at=due
        )
        trigger(
            stage, fid, dict(kind="event", signal="schedule.due", where={"schedule_id": entry.id})
        )
        with store._transaction():
            stage.commit()
            store.support.bump("u", "runs")
    now = due + timedelta(minutes=1)
    with SQLiteStore(path, clock=lambda: now) as store:
        configure(store)
        r = store.support
        assert r.count("u", "runs") == 1
        assert store.schedules.dispatch_due_schedules() == 1
        with store._transaction():
            r.rules.scan("u")
            r.rules.scan("u")
        assert len(r.rows("SELECT * FROM support_hits")) == 2
        assert len(r.rows("SELECT * FROM support_candidates WHERE kind='rule'")) == 1
        assert not store.list_events("conversation", user_id="u")
        with pytest.raises(EventError):
            store.append(
                EventInput(
                    device_id="reader",
                    producer_event_id="fake",
                    layer="notification",
                    type="support.handoff",
                    conversation_id="chat",
                    occurred_at=now,
                )
            )


def test_admin_support(tmp_path: Path) -> None:
    from aiohttp.test_utils import TestClient, TestServer
    from bs4 import BeautifulSoup

    from purin.config.models import HTTPAdminSettings, HTTPSettings
    from purin.interfaces.http import HTTPInterface

    async def scenario(store: SQLiteStore, rid: str) -> None:
        password = "local-support-test"
        interface = HTTPInterface(
            HTTPSettings(enabled=True, admin=HTTPAdminSettings(enabled=True)),
            EventGateway(store),
            environ={"PURIN_ADMIN_PASSWORD": password},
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
            assert page.status == 200
            html = BeautifulSoup(await page.text(), "html.parser")
            assert "Reading" in html.get_text()
            diagram = html.select_one("#support-flow")
            assert diagram["data-mode"] == "proactive"
            assert diagram["data-perception"] == "true"
            assert diagram["data-location"] == diagram["data-paused"] == "false"
            assert "通知层" in diagram.get_text() and "主 Agent" in diagram.get_text()
            agents = await client.get("/admin/agents", headers=headers)
            workbench = BeautifulSoup(await agents.text(), "html.parser")
            assert workbench.select_one("#agent-browser")["data-mode"] == "proactive"
            assert workbench.select_one('link[href="/admin/static/agent-flow.css"]')
            token = html.select_one("input[name=csrf]")["value"]
            for op in ("preview", "pause_rule", "restore", "pause", "resume"):
                response = await client.post(
                    "/admin/support?user=u",
                    headers=headers,
                    allow_redirects=False,
                    data={"csrf": token, "op": op, "key": rid, "version": "1", "revision": "1"},
                )
                assert response.status == (200 if op == "preview" else 303), await response.text()
                if op == "preview":
                    assert "近七天试跑" in await response.text()
                if op == "pause":
                    assert not store.support.active("u")
            assert store.support.active("u")
            assert store.support.rules.current("u", "chat", rid)["revision"] == 2
            assert not store.list_events("notification", user_id="u")

    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        configure(store)
        stage, fid = seed(store)
        rid = trigger(
            stage, fid, dict(kind="event", signal="reader.progress", where={"book_id": "db"})
        )
        with store._transaction():
            stage.commit()
        asyncio.run(scenario(store, rid))


def stage_handoff(store: SQLiteStore, policy: str = "when_idle") -> tuple[str, str, str]:
    stage, fid = seed(store)
    file = invoke(
        stage,
        "support_prepare",
        focus_id=fid,
        name="practice.md",
        content="Study",
        summary="prep",
        expires_at=END,
    )
    aid = file["artifact_id"]
    handoff = invoke(
        stage,
        "support_handoff",
        focus_id=fid,
        topic="review",
        prepared="sheet",
        suggestion="Try",
        background="reading",
        evidence_refs=["activity:1"],
        artifact_ids=[aid],
        wake_policy=policy,
        expires_at=END,
    )
    with store._transaction():
        stage.commit()
        store.support.handoffs.queue("u")
    return fid, aid, handoff["support_id"]


@pytest.mark.parametrize("cancel", [False, True])
def test_main_agent_delayed_file(tmp_path: Path, cancel: bool) -> None:
    from purin.agent.tools.devices.messaging import device_messaging_tool

    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        configure(store)
        r = store.support
        store.sessions.acquire_scheduler("a")
        fid, aid, sid = stage_handoff(store)
        job = store.sessions.claim_next()
        assert job
        run = job.job_id
        relay = r.handoffs
        assert not relay.allow_tool(run, "device_messaging")
        assert not relay.allow_tool(run, "schedule_write")
        relay.feedback("u", "chat", sid, run, "bind", "selected", "offer", None, None, "", None)
        assert relay.allow_tool(run, "device_messaging")
        tool = device_messaging_tool(
            store,
            "u",
            "chat",
            lambda: frozenset({"reader"}),
            tmp_path,
            lambda *_: pytest.fail("No history lookup"),
            lambda: "reader",
        )

        def send(ref: Any) -> Any:
            args = tool.parameters.model_validate(
                dict(
                    action="notify",
                    title="Exercises",
                    targets=["reader"],
                    notify_at=now + timedelta(minutes=1),
                    attachments=[ref],
                )
            )
            return asyncio.run(tool.execute(args, ToolContext("notify", 1, run)))

        assert send("host.md").is_error
        assert send({"artifact_id": "fake", "support_id": sid}).is_error
        result = send({"artifact_id": aid, "support_id": sid})
        assert not result.is_error, result.content
        assert not r.rows("SELECT * FROM user_notifications")
        assert r.count("u", "contacts") == 0
        assert len(r.rows("SELECT * FROM scheduled_notification_files")) == 1
        if cancel:
            r.change_focus("u", fid, "paused", "user")
            assert not relay.allow_tool(run, "quick_reply")
        now += timedelta(minutes=1)
        store.schedules.dispatch_due_schedules(notification_targets=lambda *_: ("reader",))
        assert not r.rows("SELECT * FROM scheduled_notification_files")
        assert len(r.rows("SELECT * FROM user_notifications")) == int(not cancel)
        assert r.count("u", "contacts") == int(not cancel)
        kinds = {
            row[0] for row in r.rows("SELECT kind FROM support_feedback WHERE support_id=?", sid)
        }
        assert ("cancelled" if cancel else "inbox") in kinds
        assert "accepted" not in kinds
        assert len(store.list_events("notification", user_id="u")) == 1


def test_piggyback_and_snooze(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        gateway = configure(store)
        r = store.support
        store.sessions.acquire_scheduler("a")
        fid, aid, sid = stage_handoff(store, "piggyback")
        assert store.sessions.claim_next() is None
        assert not r.count("u", "main_wakes")
        reply = asyncio.run(
            gateway.conversation.connect("reader", "chat").send("Later", occurred_at=now)
        )
        job = store.sessions.claim_next(defer_input=True)
        assert job
        inputs = store.sessions.absorb_session_inputs(
            job.job_id, messages=(), fits_inbox=lambda _: True
        )
        assert len(inputs) == 2
        assert not r.handoffs.pure(job.job_id)
        assert r.handoffs.artifact("u", "chat", sid, aid).name == "practice.md"
        due = r.now() + 300
        with pytest.raises(LookupError):
            r.handoffs.feedback(
                "u",
                "chat",
                sid,
                job.job_id,
                "call",
                "snoozed",
                "later",
                "event:fake",
                due,
                "retry",
                None,
            )
        with store._transaction():
            r.handoffs.feedback(
                "u",
                "chat",
                sid,
                job.job_id,
                "call",
                "snoozed",
                "later",
                "event:" + reply.event.event_id,
                due,
                "retry",
                None,
            )
            assert not r.available(r.focus("u", "chat", fid))
            assert r.focus("u", "chat", fid)["review_at"] == due
            now += timedelta(minutes=5)
            r.rules.scan("u")
            r.rules.scan("u")
        assert r.available(r.focus("u", "chat", fid))
        assert len(r.rows("SELECT * FROM support_candidates WHERE kind='review'")) == 1
        assert len(store.list_events("notification", user_id="u")) == 1


def test_worker_failed_decision_is_atomic(tmp_path: Path) -> None:
    class Broken:
        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            if isinstance(context.messages[-1], ToolResultMessage):
                assert not context.messages[-1].is_error
                raise RuntimeError("model failed")
            yield call(
                "support_focus",
                op="create",
                goal="Study",
                next_step="Read",
                stop_when="Done",
                evidence_refs=["activity:1"],
            )

    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        gateway = configure(store, max_runs_per_day=1)
        store.sessions.acquire_scheduler("a")
        r = store.support
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        worker = SupportWorker(store, {"u": vault}, Broken(), gateway.wakeup)
        r.signal("u", "chat", "reader.progress", "activity:1", r.now())
        asyncio.run(worker.scan("u"))
        with pytest.raises(RuntimeError, match="model failed"):
            asyncio.run(worker.work("u"))
        assert not r.rows("SELECT * FROM support_focus")
        assert not r.rows("SELECT * FROM support_actions")
        assert r.fetch("SELECT status FROM agent_runs WHERE agent='support'")[0] == "failed"
        assert r.fetch("SELECT attempts FROM support_candidates WHERE state='pending'")[0] == 1
        assert r.count("u", "runs") == 1


def test_live_service_discovers_without_chat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from purin.application.agent_architecture import AgentArchitecture
    from purin.application.models import ModelSet
    from purin.application.service import ConversationService
    from purin.config.models import AppConfig

    monkeypatch.setenv("PURIN_ADMIN_PASSWORD", "local-test-admin-password")
    cfg = AppConfig.model_validate(
        {
            "interfaces": {"http": {"enabled": True, "port": 0, "admin": {"enabled": True}}},
            "tools": {"cwd": ".", "web": {"enabled": False}},
            "events": {
                "memory": {"user_dirs": {"u": "memory"}},
                "support_agent": {"enabled": True, "mode": "prepare_only", "poll_interval": 0.05},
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
        main, support = Offline(), Offline()
        with SQLiteStore(
            tmp_path / "db", clock=lambda: NOW, records_storage_path=tmp_path / "records"
        ) as store:
            store.register_conversation("chat", "u")
            store.schedules.create_schedule(
                user_id="u",
                conversation_id="chat",
                title="Tomorrow",
                trigger_at=NOW + timedelta(hours=20),
            )
            service = ConversationService(
                cfg, ModelSet(main, {}, support_model=support), store, base_dir=tmp_path
            )
            await service.start(listen=False)
            try:
                for _ in range(300):
                    if store.support.one("SELECT 1 FROM support_actions WHERE kind='decision'"):
                        break
                    await asyncio.sleep(0.01)
                else:
                    pytest.fail("No support decision committed")
                assert service.scheduler.health()["support"]["last_run_at"]
                assert len(support.calls) == 1
                assert "Tomorrow" in support.calls[0].messages[0].text
                tools = {t.name for t in support.calls[0].tools}
                assert {"support_focus", "trigger_apply", "schedule_read", "time_query"} <= tools
                assert (
                    not {
                        "device_messaging",
                        "support_handoff",
                        "schedule_write",
                        "quick_reply",
                        "exec",
                    }
                    & tools
                )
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


def test_stale_inputs_and_budget(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        configure(store, max_model_requests_per_day=1)
        r = store.support
        r.db.execute("UPDATE support_state SET last_review=?", (r.now(),))
        stage, fid = seed(store)
        trigger(stage, fid, dict(kind="event", signal="reader.progress", where={"book_id": "db"}))
        with store._transaction():
            stage.commit()
            for i in range(10_000):
                r.signal(
                    "u",
                    "chat",
                    "desktop.window_span",
                    "activity:window" + str(i),
                    r.now(),
                    {"foreground_app": "editor"},
                )
            r.signal(
                "u", "chat", "reader.progress", "activity:old", r.now() - 4000, {"book_id": "db"}
            )
        with store._transaction():
            while r.rules.scan("u"):
                pass
        assert not r.rows("SELECT * FROM support_candidates")
        assert not r.rows("SELECT * FROM support_hits")
        assert not r.count("u", "requests")
        assert r.fetch("SELECT n FROM support_daily_stats WHERE metric='stale'")[0] == 1
        r.bump("u", "requests")
        assert r.budget_exhausted("u", 0)
        r.configure(
            SupportAgentSettings(enabled=True, mode="observe", allow_perception=True), {"u"}
        )
        r.signal("u", "chat", "reader.progress", "activity:current", r.now(), {"book_id": "db"})
        r.rules.scan("u")
        assert r.fetch("SELECT outcome FROM support_hits")[0] == "observed"
        assert not r.rows("SELECT * FROM support_candidates")
        r.configure(SupportAgentSettings(enabled=False), {"u"})
        r.signal("u", "chat", "reader.progress", "activity:disabled", r.now())
        assert not r.rows("SELECT * FROM support_signals")


def test_quiet_hours_and_contact_limit(tmp_path: Path) -> None:
    from purin.config.models import SupportHours

    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        configure(store, quiet_hours=SupportHours(start="17:00", end="19:00"))
        r = store.support
        _, _, sid = stage_handoff(store)
        assert not store.list_events("notification", user_id="u")
        assert r.count("u", "main_wakes") == 0
        now += timedelta(hours=2)
        with store._transaction():
            assert r.handoffs.queue("u")
        assert r.count("u", "main_wakes") == 1
        store.sessions.acquire_scheduler("a")
        job = store.sessions.claim_next()
        assert job
        assert r.handoffs.pure(job.job_id)
        assert not r.handoffs.output(job.job_id, "unselected")
        r.handoffs.feedback(
            "u", "chat", sid, job.job_id, "call", "selected", "yes", None, None, "", None
        )
        r.bump("u", "contacts", n=2)
        assert not r.handoffs.output(job.job_id, "blocked")
        assert not r.handoffs.allow_tool(job.job_id, "device_messaging")


def test_user_stop_scope_and_feedback_dedup(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        gateway = configure(store)
        r = store.support
        store.sessions.acquire_scheduler("a")
        fid, _, sid = stage_handoff(store, "piggyback")
        reply = asyncio.run(
            gateway.conversation.connect("reader", "chat").send("stop", occurred_at=NOW)
        )
        job = store.sessions.claim_next(defer_input=True)
        assert job
        store.sessions.absorb_session_inputs(job.job_id, messages=(), fits_inbox=lambda _: True)
        with store._transaction():
            for i in range(2):
                r.handoffs.feedback(
                    "u",
                    "chat",
                    sid,
                    job.job_id,
                    str(i),
                    "stopped",
                    "stop all",
                    "event:" + reply.event.event_id,
                    None,
                    "",
                    None,
                    stop_scope="category",
                )
        assert not r.available(r.focus("u", "chat", fid))
        assert len(r.rows("SELECT * FROM support_feedback WHERE kind='stopped'")) == 1
        assert r.fetch("SELECT blocked FROM support_preferences WHERE target='category:general'")[0]
        stage = SupportSession(r, "u", "chat", "test", r.state("u")["policy_epoch"])
        with pytest.raises(ValueError, match="USER_LOCKED"):
            invoke(
                stage,
                "support_focus",
                op="create",
                goal="New title",
                next_step="Read",
                stop_when="Done",
                evidence_refs=["activity:1"],
            )


def test_preserve_human_edit_and_retry(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        gateway = configure(store)
        store.sessions.acquire_scheduler("a")
        r = store.support
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        worker = SupportWorker(store, {"u": vault}, None, gateway.wakeup)
        stage, fid = seed(store)
        with store._transaction():
            stage.commit()
        path = "support/focus.md"
        asyncio.run(worker.publish("u", None))
        original = vault.read_text(path)
        assert "Reading" in original
        vault.resolve(path).write_text("My change", encoding="utf-8")
        r.change_focus("u", fid, "paused", "user")
        asyncio.run(worker.publish("u", None))
        assert vault.read_text(path) == "My change"
        assert r.fetch("SELECT error FROM support_publications WHERE path=?", path)[0]
        vault.resolve(path).write_text(original, encoding="utf-8")
        r.dirty("u", path)
        asyncio.run(worker.publish("u", None))
        assert "paused" in vault.read_text(path)
        assert not r.fetch("SELECT error FROM support_publications WHERE path=?", path)[0]


def test_agent_revises_observation_after_replay(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        configure(store)
        r = store.support
        stage, fid = seed(store)
        on = dict(kind="event", signal="desktop.window_span", where={"foreground_app": "editor"})
        rid = trigger(stage, fid, on)
        with store._transaction():
            stage.commit()
            assert r.rules.current("u", "chat", rid)["status"] == "observing"
            r.signal(
                "u",
                "chat",
                "desktop.window_span",
                "activity:2",
                r.now(),
                {"foreground_app": "editor"},
            )
            r.rules.scan("u")
        assert r.fetch("SELECT outcome FROM support_hits")[0] == "observed"
        assert not r.rows("SELECT 1 FROM support_candidates WHERE kind='rule'")
        next_stage = SupportSession(r, "u", "chat", "check", r.state("u")["policy_epoch"])
        catalog = invoke(next_stage, "trigger_catalog", signal="desktop.window_span")
        assert catalog["samples"]["desktop.window_span"]["ref"] == "activity:2"
        assert "mobile.location" not in catalog["signals"]
        trigger(next_stage, fid, on, rule_id=rid, expected_version=1)
        with store._transaction():
            next_stage.commit()
            assert r.rules.current("u", "chat", rid)["revision"] == 2
            assert r.rules.current("u", "chat", rid)["status"] == "active"
            r.rules.scan("u")
        assert not r.rows("SELECT 1 FROM support_candidates WHERE kind='rule'")
        assert not store.list_events("notification", user_id="u")


def test_preview_expires_and_rejects_foreign_evidence(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        configure(store)
        stage, fid = seed(store)
        spec = dict(
            schema_version=1,
            focus_id=fid,
            question="Help?",
            on={"kind": "daily", "local_time": "09:00", "weekdays": [4]},
            guards=[],
            cooldown_s=900,
            grace_s=1800,
            expires_at=END,
        )
        info = invoke(stage, "trigger_preview", spec=spec)
        assert info["next_slots"]
        store.support.signal("u", "other", "reader.progress", "activity:other", store.support.now())
        with pytest.raises(ValueError, match="OUT_OF_SCOPE"):
            invoke(
                stage,
                "trigger_apply",
                preview_token=info["preview_token"],
                change_reason="test",
                evidence_refs=["activity:other"],
            )
        now += timedelta(minutes=5)
        with pytest.raises(ValueError, match="PREVIEW_EXPIRED"):
            invoke(
                stage,
                "trigger_apply",
                preview_token=info["preview_token"],
                change_reason="test",
                evidence_refs=["activity:1"],
            )
        assert not store.support.rows("SELECT 1 FROM support_rules")
