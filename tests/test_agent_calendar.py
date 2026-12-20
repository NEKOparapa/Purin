"""Shared calendar work, short-lived support previews, and upgrades from time rules."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from purin.agent import ToolContext, ToolResult
from purin.agent.tools.conversation.schedule import AgentScheduleWriteRequest, create_schedule_tools
from purin.agent.tools.support import SupportSession
from purin.config.models import SupportAgentSettings
from purin.events.core.support import Rule
from purin.events.runtime.support_worker import SupportWorker
from purin.events.storage.sqlite import SQLiteStore

NOW = datetime(2026, 12, 16, 17, 0, tzinfo=UTC)  # 01:00 local


def _stage(store: SQLiteStore, room: str = "chat") -> SupportSession:
    r = store.support
    return SupportSession(r, "u", room, r.state("u")["policy_epoch"])


def _call(stage: SupportSession, name: str = "schedule_write", **args: Any) -> dict[str, Any]:
    tool = next(t for t in stage.tools() if t.name == name)

    async def run() -> ToolResult:
        validated = tool.parameters.model_validate(args, strict=True)
        return await tool.execute(validated, ToolContext("test", 1))

    receipt = asyncio.run(run())
    if receipt.is_error:
        raise ValueError(receipt.content)
    data = json.loads(receipt.content)
    assert isinstance(data, dict)
    return data


def _setup(store: SQLiteStore) -> SupportSession:
    store.register_conversation("chat", "u")
    store.register_conversation("other", "u")
    r = store.support
    r.configure(SupportAgentSettings(allow_perception=True), {"u"})
    r.signal("u", "chat", "conversation.settled", "signal:1", r.now())
    stage = _stage(store)
    assert "support_focus" not in {t.name for t in stage.tools()}
    return stage


def test_weekdays_and_work_in_all_directions(tmp_path: Path) -> None:
    now = NOW + timedelta(hours=9)  # Thursday 10:00 Shanghai
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        stage = _setup(store)
        r = store.support
        main = {t.name: t for t in create_schedule_tools(store, "chat", store.timezone)}
        names = {t.name for t in stage.tools()}
        assert {"schedule_write", "schedule_read", "schedule_edit"} <= names
        assert not {"support_message", "support_artifact_read", "support_trigger"} & names

        def call(name: str, **kwargs: Any) -> dict[str, Any]:
            tool = main[name]
            args = tool.parameters.model_validate(kwargs, strict=True)
            answer = asyncio.run(tool.execute(args, ToolContext("test", 1)))
            assert not answer.is_error, answer.content
            return json.loads(answer.content)

        own = call("schedule_write", title="main-only", daily_time="10:01")
        assert own["item"]["recipient"] == "main"
        call(
            "schedule_write",
            title="study",
            recipient="support",
            content="verify the board",
            trigger_at=(now + timedelta(minutes=1)).isoformat(),
        )
        review = _call(stage, title="self-review", daily_time="10:01", weekdays=[6, 4])
        assert review["item"]["weekdays"] == [4, 6] and review["item"]["recipient"] == "support"
        with pytest.raises(ValueError, match="DUPLICATE"):
            _call(stage, title="self-review", daily_time="10:01", weekdays=[4, 6])
        _call(
            stage,
            title="result",
            content="review references",
            recipient="main",
            trigger_at=(now + timedelta(minutes=1)).isoformat(),
        )
        assert len(_call(stage, "schedule_read")["items"]) == 4
        assert len(call("schedule_read")["items"]) == 2
        with store._transaction():
            stage.commit()
        assert len(call("schedule_read", recipient="support")["items"]) == 2
        assert not _call(_stage(store, "other"), "schedule_read")["items"]
        with pytest.raises(ValueError):
            _call(_stage(store, "other"), "schedule_read", id=review["schedule_id"])
        with pytest.raises(ValueError):
            _call(_stage(store), "schedule_edit", id=own["schedule_id"], delete=True)
        with pytest.raises(ValueError):
            _call(_stage(store), title="alert", action="notify_device", daily_time="10:01")
        assert not store.schedules.dispatch_due_schedules()
        now += timedelta(minutes=1)
        assert store.schedules.dispatch_due_schedules() == 4
        assert store.schedules.dispatch_due_schedules() == 0
        events = store.list_events("notification", user_id="u")
        assert [e.type for e in events] == ["schedule.due", "schedule.due"]
        support_due = next(e for e in events if e.source_id == "支援 Agent")
        assert support_due.payload["content"] == "review references"
        assert support_due.wake_policy == "when_idle"
        assert "支援 Agent" in store.sessions.input_message(support_due).text
        assert {e.payload["title"] for e in events} == {"main-only", "result"}
        pending = r.rows("SELECT * FROM support_candidates WHERE kind='schedule'")
        assert {b["reason"] for b in pending} == {"study", "self-review"}
        worker = SupportWorker(store, {}, None)
        assert all(worker.valid(b) for b in pending)
        assert any(worker.details(b)[0]["content"] == "verify the board" for b in pending)
        detail = call("schedule_read", id=review["schedule_id"])["item"]
        assert datetime.fromisoformat(detail["trigger_at"]) == now + timedelta(days=2)
        assert not r.rows("SELECT * FROM user_notifications")
        now += timedelta(days=1)
        assert store.schedules.dispatch_due_schedules() == 1
        assert (
            sum(e.type == "schedule.due" for e in store.list_events("notification", user_id="u"))
            == 3
        )


def test_support_calendar_wakes_main_and_respects_contact_settings(tmp_path: Path) -> None:
    from purin.agent import AssistantMessage
    from purin.events.core.types import Device, EventInput

    now = NOW + timedelta(hours=9)
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        _setup(store)
        store.sessions.acquire_scheduler("scheduler")
        store.register_device(Device(device_id="phone", user_id="u"))
        store.append(
            EventInput(
                layer="conversation",
                type="user.message",
                device_id="phone",
                conversation_id="chat",
                producer_event_id="user",
                occurred_at=now,
                payload={"text": "Review this"},
            )
        )

        def finish(job_id: str) -> None:
            assert store.sessions.finish_reply_attempt(
                job_id,
                messages=(*store.sessions.get_run_messages(job_id), AssistantMessage("OK")),
                response="OK",
            )

        user_job = store.sessions.claim_next()
        assert user_job and not store.schedules.support_only(user_job.job_id)
        finish(user_job.job_id)
        for delay, allowed in [(1, True), (10, False), (180, True), (600, False)]:
            now += timedelta(minutes=delay)
            store.sessions.acquire_scheduler("scheduler")
            due = now + timedelta(seconds=1)
            store.schedules.create_schedule(
                user_id="u",
                conversation_id="chat",
                created_by="support",
                recipient="main",
                title="Review",
                trigger_at=due,
            )
            now = due
            assert store.schedules.dispatch_due_schedules() == 1
            job = store.sessions.claim_next()
            assert job and job.wake_policy == "when_idle"
            event = store.get_event(job.event_id)
            assert event.type == "schedule.due" and event.reply_device_id == "phone"
            assert store.schedules.support_only(job.job_id)
            assert store.schedules.allow_tool(job.job_id, "end_session")
            assert not store.schedules.allow_tool(job.job_id, "exec")
            assert store.schedules.allow_tool(job.job_id, "user_message") is allowed
            assert store.schedules.allow_tool(job.job_id, "device_notify") is allowed
            finish(job.job_id)
            assert bool(store.outputs.list_outputs(job_id=job.job_id)) is allowed
        assert store.support.count("u", "contacts") == 2


def test_prepare_only_is_quiet_and_schedule_permissions() -> None:
    with SQLiteStore(clock=lambda: NOW) as store:
        _setup(store)
        r = store.support
        r.configure(SupportAgentSettings(mode="prepare_only"), {"u"})
        stage = _stage(store)
        assert "support_message" not in {t.name for t in stage.tools()}
        with pytest.raises(ValueError):
            _call(stage, title="forbidden", recipient="main", daily_time="02:00")
        with pytest.raises(ValueError):
            _call(stage, title="past", trigger_at=NOW.isoformat())
        with pytest.raises(ValueError):
            _call(
                stage,
                title="late",
                daily_time="02:00",
                until_at=(NOW + timedelta(minutes=30)).isoformat(),
            )
        own = _call(stage, title="future", daily_time="02:00")
        with store._transaction():
            stage.commit()
        with pytest.raises(ValueError):
            _call(_stage(store), "schedule_edit", id=own["schedule_id"], recipient="main")
        stage = _stage(store)
        _call(stage, "schedule_edit", id=own["schedule_id"], delete=True)
        assert not _call(stage, "schedule_read")["items"]
        with store._transaction():
            stage.commit()
        assert not r.rows("SELECT 1 FROM schedules")


@pytest.mark.parametrize(
    "fields",
    [
        {},
        {"signal": "reader.progress"},
        {"where": {"at_end": True}},
        {"count": 1},
        {"daily_time": "01:30", "signal": "reader.progress", "count": 0, "within_minutes": 30},
        {"daily_time": "02:00", "time_range": ["02:00", "05:00"]},
        {"trigger_at": "2026-12-17T02:00:00"},
        {"trigger_at": "2026-12-17T02:00:00+08:00", "daily_time": "01:30"},
        {"daily_time": "24:00"},
        {"daily_time": "02:00", "weekdays": [4, 4]},
        {"daily_time": "02:00", "weekdays": [0]},
        {"weekdays": [1]},
        {"daily_time": "02:00", "expected_version": 1},
    ],
)
def test_invalid_or_event_dependent_inputs_are_rejected(fields: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        AgentScheduleWriteRequest.model_validate(dict(title="test", **fields), strict=True)


def test_v62_migration_keeps_legacy_timer_and_versions(tmp_path: Path) -> None:
    path = tmp_path / "before.sqlite3"
    with SQLiteStore(path, clock=lambda: NOW) as store:
        _setup(store)
        r = store.support
        spec = Rule.model_validate_json(
            json.dumps(
                dict(
                    schema_version=1,
                    question="legacy",
                    on=dict(kind="daily", local_time="03:00", weekdays=list(range(1, 8))),
                    cooldown_s=900,
                    grace_s=600,
                    expires_at=(NOW + timedelta(days=3)).isoformat(),
                )
            )
        )
        r.db.executescript("""
            CREATE TABLE support_focus(id TEXT PRIMARY KEY,user_id TEXT,room TEXT,
                status TEXT,expires REAL,category TEXT,target TEXT);
            INSERT INTO support_focus VALUES('f','u','chat','active',4000000000,'test','test');
            CREATE TABLE support_preferences(user_id TEXT,room TEXT,target TEXT,blocked INTEGER,
                snooze REAL,windows TEXT);
            ALTER TABLE support_candidates ADD COLUMN focus_id TEXT;
        """)
        legacy = (
            Path(__file__).parents[1] / "src/purin/events/storage/legacy_support.sql"
        ).read_text(encoding="utf8")
        r.db.executescript(
            legacy[
                legacy.index("CREATE TABLE support_actions") : legacy.index(
                    "CREATE TABLE support_daily_stats"
                )
            ]
        )
        from purin.events.storage.schema import SchemaManager

        SchemaManager._apply_schema(r.db, "legacy_support_timers.sql")
        raw = json.dumps(dict(spec.model_dump(mode="json"), focus_id="f"))
        r.db.execute(
            "INSERT INTO support_rules(id,user_id,focus_id,revision,status,fingerprint,next_due,"
            "expires,effective_seq,effective,spec,room) VALUES('old','u','f',1,'active',"
            "'old',?,?,0,?,?,'chat')",
            (r.now() + 7200, r.now() + 3 * 86400, r.now(), raw),
        )
        r.db.execute(
            "INSERT INTO support_rule_versions VALUES('u','old',1,?,?,'agent','test','[]','{}')",
            (raw, r.now()),
        )
        r.db.executescript("""
            DROP INDEX support_active_spec;
            ALTER TABLE support_rules DROP COLUMN room;
            CREATE UNIQUE INDEX support_active_spec ON support_rules(user_id,focus_id,fingerprint)
             WHERE status IN ('active','observing','paused');
            PRAGMA user_version=62;
        """)
    with SQLiteStore(path, clock=lambda: NOW) as store:
        r = store.support
        r.configure(SupportAgentSettings(allow_perception=True), {"u"})
        assert not r.one("PRAGMA foreign_key_check")
        row = r.fetch("SELECT * FROM schedules WHERE recipient='support'")
        assert row["conversation_id"] == "chat" and row["daily_time"] == "03:00"
        assert not r.rows("PRAGMA table_info(support_rules)")
        assert datetime.fromisoformat(row["trigger_at"]) == NOW + timedelta(hours=2)
        archive = json.loads(row["legacy"])
        assert "focus_id" not in archive["original"]["spec"]
        assert archive["versions"][0]["spec"] == archive["original"]["spec"]


def test_upgrade_v65_active_paused_retired_and_obsolete_timers(tmp_path: Path) -> None:
    import sqlite3

    from purin.events.storage.schema import SchemaManager

    path = tmp_path / "old.db"
    now = NOW
    with sqlite3.connect(path) as db:
        for name in (
            "schema",
            "legacy_support",
            "legacy_support_timers",
            "legacy_for_you",
            "client_state",
        ):
            SchemaManager._apply_schema(db, name + ".sql")
        db.executescript("""
            DROP TABLE support_material_state;
            ALTER TABLE notification_deliveries ADD COLUMN is_target INTEGER NOT NULL DEFAULT 1;
            INSERT INTO conversations VALUES('chat','u');
            PRAGMA user_version=64;
        """)
        # Recreate the previous calendar before using the current schema manager.
        from purin.events.storage.schema import _upgrade_to_65

        _upgrade_to_65(db)
        db.execute("PRAGMA user_version=65")
        due = now + timedelta(minutes=1)
        for label, status in [
            ("review", "active"),
            ("hold", "paused"),
            ("end", "retired"),
            ("obsolete", "active"),
        ]:
            timing = (
                dict(kind="at", at=due.isoformat())
                if label != "obsolete"
                else dict(kind="event", signal="desktop.window_span")
            )
            spec = dict(
                schema_version=1,
                question=label,
                on=timing,
                guards=[],
                cooldown_s=900,
                grace_s=600,
                expires_at=(now + timedelta(hours=1)).isoformat(),
            )
            db.execute(
                "INSERT INTO support_rules(id,user_id,room,revision,status,fingerprint,"
                "next_due,expires,effective_seq,effective,spec) "
                "VALUES(?,'u','chat',1,?,?,?,?,0,?,?)",
                (
                    label,
                    status,
                    label,
                    due.timestamp(),
                    now.timestamp() + 3600,
                    now.timestamp(),
                    json.dumps(spec),
                ),
            )
    with SQLiteStore(path, clock=lambda: now) as store:
        r = store.support
        r.configure(SupportAgentSettings(), {"u"})
        items, _ = store.schedules.list_schedules(user_id="u", conversation_id="chat")
        assert {i.title: i.status for i in items} == {
            "review": "scheduled",
            "hold": "paused",
            "end": "triggered",
            "obsolete": "triggered",
        }
        assert not store.schedules.dispatch_due_schedules()
        now = due
        assert store.schedules.dispatch_due_schedules() == 1
        assert not store.schedules.dispatch_due_schedules()
        assert r.fetch("SELECT reason FROM support_candidates")[0] == "review"
        assert not r.one("PRAGMA foreign_key_check")
        assert not r.one("PRAGMA table_info(support_rules)")


def test_real_scheduler_delivers_both_agents_work(tmp_path: Path) -> None:
    from purin.agent import AssistantMessage
    from purin.application.models import ModelSet
    from purin.application.service import ConversationService
    from purin.config.models import AppConfig

    class Recorder:
        def __init__(self) -> None:
            self.inputs: list[str] = []

        async def stream(self, context: Any):
            self.inputs.append(str(context.messages))
            yield AssistantMessage("")

    async def run() -> None:
        now = datetime(2026, 12, 21, 2, 0, tzinfo=UTC)
        main = Recorder()
        support = Recorder()
        config = AppConfig.model_validate(
            {
                "interfaces": {"http": {"enabled": True, "port": 0, "admin": {"enabled": False}}},
                "tools": {"cwd": ".", "web": {"enabled": False}},
                "events": {
                    "memory": {"user_dirs": {"demo": "memory"}},
                    "support_agent": {
                        "enabled": True,
                        "mode": "proactive",
                        "poll_interval": 0.05,
                        "allow_web": False,
                    },
                    "perception_agent": {"enabled": False},
                    "perception": {
                        "audio": {"storage_path": "audio"},
                        "image": {"storage_path": "images"},
                    },
                },
            }
        )
        with SQLiteStore(
            tmp_path / "smoke.db", clock=lambda: now, records_storage_path=tmp_path / "records"
        ) as store:
            store.register_conversation("calendar", "demo")
            service = ConversationService(
                config, ModelSet(main, {}, support_model=support), store, base_dir=tmp_path
            )
            await service.start(listen=False)
            try:
                for actor, target, body in (
                    ("main", "support", "board-history-1"),
                    ("support", "support", "revisit-2"),
                    ("support", "main", "make-decision-3"),
                    ("main", "main", "summary-4"),
                ):
                    store.schedules.create_schedule(
                        user_id="demo",
                        conversation_id="calendar",
                        title="test-" + body,
                        content="details-" + body,
                        trigger_at=now + timedelta(seconds=1),
                        created_by=actor,
                        recipient=target,
                    )
                now += timedelta(seconds=1)
                for _ in range(250):
                    if (
                        len(support.inputs) >= 2
                        and "details-summary-4" in str(main.inputs)
                        and "details-make-decision-3" in str(main.inputs)
                    ):
                        break
                    await asyncio.sleep(0.04)
                assert "details-summary-4" in str(main.inputs)
                assert "details-make-decision-3" in str(main.inputs)
                assert "details-board-history-1" in str(support.inputs)
                assert "details-revisit-2" in str(support.inputs)
                assert len(support.inputs) == 2
                assert "details-board-history-1" not in str(main.inputs)
                assert "details-summary-4" not in str(support.inputs)
                assert not store.support.rows("SELECT * FROM user_notifications")
            finally:
                await service.aclose()

    asyncio.run(run())
