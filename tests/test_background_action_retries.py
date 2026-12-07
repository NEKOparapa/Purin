import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from functools import partial
from importlib.resources import files
from pathlib import Path

import pytest

from purin.agent import AgentContext, AssistantMessage, ToolCall, ToolResultMessage
from purin.agent.tools.registry import create_background_tools
from purin.config.models import MemorySettings, PerceptionAgentSettings
from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.integrations.connectors import ConnectorManager
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.storage.repositories.records import RecordBatchInput, RecordInput
from purin.events.storage.schema import SCHEMA_VERSION
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


@pytest.mark.parametrize("channel", [
    "maintenance", "perception", "conversation", "records", "single-cancelled-record", "daily",
])
def test_scheduler_reuses_created_reminders_on_background_retry(tmp_path: Path, channel: str):
    database = tmp_path / "state.sqlite"
    now = datetime(2026, 2, 1, 3, tzinfo=UTC)
    vault = MemoryVault(tmp_path / "vault")
    vault.initialize()
    scope = {"user_id": "owner", "conversation_id": "room"}
    receipts: list[list[str]] = []

    class Model:
        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            if isinstance(context.messages[-1], ToolResultMessage):
                results = [m for m in context.messages if isinstance(m, ToolResultMessage)]
                assert len(results) == 2 and all(not m.is_error for m in results)
                receipts.append([json.loads(m.content)["item"]["id"] for m in results])
                if len(receipts) == 1:
                    if channel == "single-cancelled-record":
                        raise asyncio.CancelledError("interrupted during shutdown")
                    raise RuntimeError("interrupted after creating both reminders")
                yield AssistantMessage("Done")
                return
            args = {"operation": "create", "title": "same",
                    "trigger_at": "2026-02-05T03:00:00+00:00"}
            yield AssistantMessage(tool_calls=tuple(
                ToolCall(f"attempt-{len(receipts)}-call-{i}", "schedule_write", args)
                for i in range(2)
            ))

    async def input_(store: SQLiteStore, text: str) -> None:
        gateway = EventGateway(store)
        if channel in {"records", "single-cancelled-record"}:
            entries = [text, "second"] if text == "first" and channel == "records" else [text]
            await gateway.record.connect("phone").submit(RecordBatchInput(
                record_type="document", items=[
                    RecordInput(occurred_at=now, content=f"document text about {entry}")
                    for entry in entries
                ],
            ))
        elif channel == "perception":
            await gateway.perception.connect("phone", conversation_id="room").observe(
                "activity", text, occurred_at=now,
            )
        elif channel == "conversation":
            await gateway.conversation.connect("phone", "room").send(text)
        elif channel == "daily":
            day = now.date() - timedelta(days=1)
            path = tmp_path / "vault" / "note" / "daily" / f"{day.isoformat()}.md"
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_text(f"---\nreview_at: {day.isoformat()}\n---\n\n{text}\n", encoding="utf-8")

    async def process(store: SQLiteStore) -> None:
        factory = partial(create_background_tools, store, timezone="UTC", workspace=tmp_path,
                          devices=None, connectors=ConnectorManager())
        if channel == "perception":
            worker = PerceptionWorker(store, {"owner": vault}, Model(), PerceptionAgentSettings(),
                                      timezone="UTC", tool_factory=factory)
            assert (await worker.process_user("owner", force=True))[0]
        else:
            memory = MemoryWorker(store, {"owner": vault}, Model(), MemorySettings(),
                                  timezone="UTC", tool_factory=factory)
            assert await memory.process_user("owner")

    with SQLiteStore(database, clock=lambda: now) as store:
        store.register_conversation("room", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
        asyncio.run(input_(store, "first"))
        exception = asyncio.CancelledError if channel == "single-cancelled-record" else RuntimeError
        with pytest.raises(exception, match="interrupted"):
            asyncio.run(process(store))
        assert len(store.schedules.list_schedules(**scope)[0]) == 2

    with SQLiteStore(database, clock=lambda: now) as store:
        # New source material can arrive before recovery; the original calls retain their IDs.
        asyncio.run(input_(store, "arrived before retry"))
        asyncio.run(process(store))
        assert receipts[0] == receipts[1] and receipts[0][0] != receipts[0][1]
        assert len(store.schedules.list_schedules(**scope)[0]) == 2
        now += timedelta(days=1)
        asyncio.run(input_(store, "new batch"))
        asyncio.run(process(store))
        assert set(receipts[0]).isdisjoint(receipts[2])
        assert len(store.schedules.list_schedules(**scope)[0]) == 4


@pytest.mark.parametrize("reschedule", [False, True])
def test_memory_receipt_keeps_its_first_batch_across_new_work_and_restart(
    tmp_path: Path, reschedule: bool,
) -> None:
    db_path = tmp_path / "receipt.sqlite"
    now = datetime(2026, 2, 1, 2, 59, tzinfo=UTC)
    scope = {"user_id": "owner", "conversation_id": "room"}
    reminders: list[str] = []
    receipt_channels: list[str] = []
    vault = MemoryVault(tmp_path / "vault")
    vault.initialize()

    class Model:
        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            if isinstance(context.messages[-1], ToolResultMessage):
                reminders.append(json.loads(context.messages[-1].content)["item"]["id"])
                if len(reminders) == 1:
                    raise RuntimeError("interrupted after creating reminder")
                yield AssistantMessage("done")
            elif any("original-receipt" in getattr(m, "text", "") for m in context.messages):
                receipt_channels.append(context.system_prompt.split("来源：", 1)[1].splitlines()[0])
                yield AssistantMessage(tool_calls=(ToolCall("remind", "schedule_write", {
                    "operation": "create", "title": "follow up",
                    "trigger_at": "2026-02-03T03:00:00+00:00",
                }),))
            else:
                yield AssistantMessage("no action needed")

    def worker(store: SQLiteStore) -> MemoryWorker:
        factory = partial(create_background_tools, store, timezone="UTC", workspace=tmp_path,
                          devices=None, connectors=ConnectorManager())
        return MemoryWorker(store, {"owner": vault}, Model(), MemorySettings(),
                            timezone="UTC", tool_factory=factory)

    with SQLiteStore(db_path, clock=lambda: now) as store:
        store.register_conversation("room", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
        with store.agent_runs.track("owner", "memory", "conversation") as origin:
            store.remote_tools.create(**scope, device_id="phone", tool="device_status",
                                      arguments={}, timeout_seconds=30, run_id=origin.tool_run_id,
                                      call_id="original-receipt")
        now += timedelta(minutes=1)
        assert store.remote_tools.expire() == 1
        with pytest.raises(RuntimeError, match="interrupted after"):
            asyncio.run(worker(store).process_user("owner"))

    with SQLiteStore(db_path, clock=lambda: now) as store:
        if reschedule:
            store.memory.set_schedule("owner", local_time="03:05", timezone="UTC")
            now += timedelta(minutes=5)
        asyncio.run(EventGateway(store).conversation.connect("phone", "room").send("new input"))
        memory = worker(store)
        assert asyncio.run(memory.process_user("owner"))
        assert store.memory.profile_status("owner").cursor > 0
        for _ in range(3):
            if not asyncio.run(memory.process_user("owner")):
                break
        assert len(reminders) == 2 and reminders[0] == reminders[1]
        assert receipt_channels == ["maintenance", "maintenance"]
        assert len(store.schedules.list_schedules(**scope)[0]) == 1
        assert store.memory.schedule("owner").next_run_at > now
        assert store._connection.execute(
            "SELECT delivered_to FROM agent_tool_receipts"
        ).fetchone()[0] is not None


def test_device_submission_reuses_resource_across_attempts_only(tmp_path: Path) -> None:
    path = tmp_path / "state.sqlite"
    saved: dict[tuple[str, str, str], tuple[str, ...]] = {}
    for attempt in range(2):
        with SQLiteStore(path) as store:
            for user, role, batch in (("owner", "memory", "one"), ("owner", "memory", "two"),
                                      ("owner", "perception", "one"), ("other", "memory", "one")):
                room, device = f"{user}-room", f"{user}-phone"
                store.register_conversation(room, user)
                store.register_device(Device(device_id=device, user_id=user))
                with store.agent_runs.track(user, role, "same-channel", batch_key=batch) as run:
                    ids = []
                    for position in (0, 0, 1):
                        call = store.remote_tools.create(
                            user_id=user, conversation_id=room, device_id=device,
                            tool="device_status", arguments={}, timeout_seconds=30,
                            run_id=run.tool_run_id, call_id=f"{attempt}-{position}",
                            available=attempt == 0,
                        )
                        ids.append(call.id)
                    assert ids[0] == ids[1] != ids[2]
                    assert saved.setdefault((user, role, batch), tuple(ids)) == tuple(ids)
    assert len({resource for ids in saved.values() for resource in ids}) == 8


def test_v48_upgrade_keeps_prior_data_and_untracked_run_ids(tmp_path: Path) -> None:
    path = tmp_path / "old.sqlite"
    schema = files("purin.events.storage")
    with closing(sqlite3.connect(path)) as db, db:
        for name in ("schema", "agent_runs", "activity_projections", "perception_run_reads",
                     "agent_tool_receipts"):
            db.executescript(schema.joinpath(f"{name}.sql").read_text("utf-8"))
        db.execute("PRAGMA user_version=48")
        db.execute("INSERT INTO conversations VALUES('room','owner')")
        db.execute("INSERT INTO agent_runs(user_id,agent,channel,started_at,status) "
                   "VALUES('owner','memory','maintenance','2026-01-01','completed')")
    with SQLiteStore(path) as store:
        origin = store.agent_runs.tool_origin("owner", "background:1")
        assert origin is not None and origin["batch_key"] is None
        assert store.get_conversation_user("room") == "owner"
        assert store._connection.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION


def test_v49_upgrade_recovers_unconfirmed_memory_receipt_and_keeps_activity(tmp_path: Path) -> None:
    from dataclasses import asdict

    from purin.agent import UserMessage
    from purin.events.storage.codec import encode_json
    from purin.events.storage.repositories.agent_runs import _redacted

    path = tmp_path / "old.sqlite"
    schema = files("purin.events.storage")
    with closing(sqlite3.connect(path)) as db, db:
        for name in ("schema", "agent_runs", "activity_projections", "perception_run_reads",
                     "agent_tool_receipts", "background_actions"):
            db.executescript(schema.joinpath(f"{name}.sql").read_text("utf-8"))
        db.execute("PRAGMA user_version=49")

        def stamp(hour: int) -> str:
            return f"2026-01-01T{hour:02d}:00:00Z"

        def run(user: str, batch: str, hour: int, *, status: str = "failed",
                agent: str = "memory", finish: int | None = None) -> int:
            cursor = db.execute(
                "INSERT INTO agent_runs(user_id,agent,channel,started_at,finished_at,status,"
                "batch_key) VALUES(?,?,'maintenance',?,?,?,?)",
                (user, agent, stamp(hour), stamp(hour if finish is None else finish),
                 status, batch),
            )
            assert cursor.lastrowid is not None
            return cursor.lastrowid

        def receipt(origin: int, call: str, *, hour: int = 1, secret: bool = True,
                    confirmed: int | None = None) -> str:
            raw = json.dumps({
                "run_id": f"background:{origin}", "call_id": call, "type": "terminal_tool.result",
                "id": f"rc_{call}", "occurred_at": stamp(hour), "conversation_id": "room",
                "channel": "maintenance", "result": {"content": "OTP 123456" if secret else "OK"},
            }, ensure_ascii=False, separators=(",", ":"))
            db.execute(
                "INSERT INTO agent_tool_receipts(origin_run_id,content,delivered_to) VALUES(?,?,?)",
                (origin, raw, confirmed),
            )
            return raw

        def log(reader: int, raw_messages: list[str], hour: int) -> None:
            messages = [UserMessage("本批资料", origin="整理资料")]
            messages.extend(
                UserMessage(f"【新到的记忆工具回执】\n{raw}", origin="工具回执")
                for raw in raw_messages
            )
            for seq, message in enumerate(messages, 1):
                db.execute("INSERT INTO agent_run_messages VALUES(?,?,?,?)", (
                    reader, seq, stamp(hour), encode_json(_redacted(asdict(message))),
                ))

        source = run("owner", "origin", 0, status="completed")
        other = run("other", "origin", 0, status="completed")
        perception = run("owner", "origin", 0, status="completed", agent="perception")
        confirmed = run("owner", "successful-read", 1, status="completed", finish=2)
        receipt(source, "confirmed", confirmed=confirmed)
        other_raw = receipt(other, "other")
        receipt(perception, "perception")
        page = [receipt(source, f"read-{i}", secret=i != 2, hour=3) for i in range(8)]
        assert _redacted(page[0]) == "[敏感信息已隐藏]"
        first = run("owner", "first", 4)
        retry = run("owner", "acted", 5)
        for reader, hour in ((first, 4), (retry, 5)):
            log(reader, page, hour)
        db.execute("INSERT INTO background_action_calls VALUES(?, 'create', 'fp', 0, 'schedule')",
                   (retry,))
        receipt(source, "next", hour=6)
        other_reader = run("other", "own-batch", 5)
        log(other_reader, [other_raw], 5)
        receipt(other, "other-unread", hour=6)

        # Both possible results render identically while the first acknowledgement overlaps
        # the read. The transcript cannot establish that the second result was read.
        ambiguous = run("overlap", "origin", 0, status="completed")
        overlapping = run("overlap", "successful-read", 1, status="completed", finish=3)
        earlier = receipt(ambiguous, "earlier", confirmed=overlapping)
        receipt(ambiguous, "uncertain", hour=2)
        log(run("overlap", "interrupted", 3), [earlier], 3)
        db.execute("INSERT INTO activity_items VALUES(1,'activity',7,'owner','key',0,'{}','{}',1)")

    with SQLiteStore(path) as store:
        db = store._connection
        saved = {
            json.loads(raw)["call_id"]: (reader, delivered)
            for raw, reader, delivered in db.execute(
                "SELECT content,first_reader,delivered_to FROM agent_tool_receipts"
            )
        }
        assert saved == {
            "confirmed": (None, confirmed), "other": (other_reader, None),
            "other-unread": (None, None),
            "perception": (None, None), "next": (None, None), "earlier": (None, overlapping),
            "uncertain": (None, None), **{f"read-{i}": (retry, None) for i in range(8)},
        }
        assert store.agent_runs.unfinished_memory_receipt_batch("owner") == ("maintenance", "acted")
        with store.agent_runs.track("owner", "memory", "conversation", batch_key="new") as new:
            assert new.pending_tool_receipts() == (None, ())
        with store.agent_runs.track("owner", "memory", "maintenance", batch_key="acted") as attempt:
            assert attempt.pending_tool_receipts()[1] == tuple(page)
        assert db.execute("SELECT activity_id FROM activity_items").fetchone()[0] == "activity"
        assert "after_receipt" not in {
            row[1] for row in db.execute("PRAGMA table_info(activity_items)")
        }
        assert not db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name='device_observations'"
        ).fetchone()


def test_perception_cursor_and_delayed_receipt_commit_together(tmp_path: Path) -> None:
    database = tmp_path / "receipt-retry.sqlite"
    now = datetime(2026, 2, 1, 3, tzinfo=UTC)
    vault = MemoryVault(tmp_path / "vault")
    vault.initialize()
    scope = {"user_id": "owner", "conversation_id": "room"}
    reminder_ids = []

    class Model:
        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            last = context.messages[-1]
            if isinstance(last, ToolResultMessage):
                reminder_ids.append(json.loads(last.content)["item"]["id"])
                yield AssistantMessage("Done")
                return
            assert "status-call" in last.text
            yield AssistantMessage(tool_calls=(ToolCall("reminder", "schedule_write", {
                "operation": "create", "title": "follow up",
                "trigger_at": "2026-02-02T03:00:00+00:00",
            }),))

    async def process(store: SQLiteStore) -> None:
        worker = PerceptionWorker(
            store, {"owner": vault}, Model(), PerceptionAgentSettings(), timezone="UTC",
            tool_factory=partial(create_background_tools, store, timezone="UTC",
                                 workspace=tmp_path, devices=None, connectors=ConnectorManager()),
        )
        assert (await worker.process_user("owner", force=True))[0]

    with SQLiteStore(database, clock=lambda: now) as store:
        store.register_conversation("room", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        with store.agent_runs.track("owner", "perception", "activity") as origin:
            store.remote_tools.create(**scope, device_id="phone", tool="device_status",
                                      arguments={}, timeout_seconds=30, run_id=origin.tool_run_id,
                                      call_id="status-call")
        now += timedelta(minutes=1)
        assert store.remote_tools.expire() == 1
        asyncio.run(EventGateway(store).perception.connect("phone", conversation_id="room")
                    .observe("activity", "first", occurred_at=now))
        # Fail the actual COMMIT after all statements, including the receipt update, succeeded.
        store._connection.executescript("""
            CREATE TABLE invalid_finish(run_id INTEGER REFERENCES agent_runs(id)
                DEFERRABLE INITIALLY DEFERRED);
            CREATE TEMP TRIGGER fail_finish AFTER UPDATE OF delivered_to ON agent_tool_receipts
            BEGIN INSERT INTO invalid_finish VALUES(-1); END;
        """)
        with pytest.raises(sqlite3.IntegrityError):
            asyncio.run(process(store))
        assert store.perception_agent.get_state("owner").processed_seq == 0
        assert store._connection.execute(
            "SELECT delivered_to FROM agent_tool_receipts"
        ).fetchone()[0] is None
        assert store._connection.execute(
            "SELECT status FROM agent_runs ORDER BY id DESC"
        ).fetchone()[0] == "failed"

    with SQLiteStore(database, clock=lambda: now) as recovered:
        recovered.sessions.acquire_scheduler("recovery")
        asyncio.run(EventGateway(recovered).perception.connect("phone", conversation_id="room")
                    .observe("activity", "arrived before restart", occurred_at=now))
        asyncio.run(process(recovered))
        assert len(reminder_ids) == 2 and reminder_ids[0] == reminder_ids[1]
        assert len(recovered.schedules.list_schedules(**scope)[0]) == 1
        state = recovered.perception_agent.get_state("owner")
        assert state.processed_seq == state.scored_seq > 0
        assert recovered._connection.execute(
            "SELECT status FROM agent_runs JOIN agent_tool_receipts ON delivered_to=agent_runs.id"
        ).fetchone()[0] == "completed"


def test_perception_attempt_cannot_advance_after_scheduler_takeover(tmp_path: Path) -> None:
    database = tmp_path / "takeover.sqlite"
    now = datetime(2026, 2, 1, tzinfo=UTC)
    scope = {"user_id": "owner", "conversation_id": "room"}
    with SQLiteStore(database, clock=lambda: now) as store:
        store.sessions.acquire_scheduler("first", lease_seconds=10)
        store.register_device(Device(device_id="phone", user_id="owner"))
        store.register_conversation("room", "owner")
        asyncio.run(EventGateway(store).perception.connect("phone").observe("activity", "first"))
        repository = store.perception_agent
        state = asyncio.run(repository.refresh_bucket("owner"))
        assert state.scored_seq > 0
        with pytest.raises(RuntimeError, match="already finished"), repository.track_page(
            "owner", after_seq=0, through_seq=state.scored_seq,
        ) as stale:
            now += timedelta(seconds=11)
            with SQLiteStore(database, clock=lambda: now) as replacement:
                replacement.sessions.acquire_scheduler("replacement")
                with pytest.raises(ValueError, match="运行已结束"):
                    store.schedules.create_schedule(
                        **scope, title="stale reminder", trigger_at=now,
                        run_id=stale.tool_run_id, call_id="stale",
                    )
                assert not replacement.schedules.list_schedules(**scope)[0]
        assert repository.get_state("owner").processed_seq == 0
        assert store._connection.execute(
            "SELECT status FROM agent_runs"
        ).fetchone()[0] == "cancelled"
