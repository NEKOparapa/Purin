import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from purin.agent import AssistantMessage
from purin.events.core import Device, EventInput, SchedulerBusyError, WakePolicy
from purin.events.storage import schema
from purin.events.storage.schema import SCHEMA_VERSION
from purin.events.storage.sqlite import SQLiteStore


def _start(store: SQLiteStore) -> None:
    store.register_device(Device(device_id="phone", user_id="user"))
    store.register_conversation("room", "user")
    store.sessions.acquire_scheduler("owner")


def _notify(
    store: SQLiteStore, name: str, *, expires: datetime | None = None,
    policy: WakePolicy = "checkpoint",
) -> str:
    receipt = store.append(EventInput(
        producer_event_id=name, device_id="phone", reply_device_id="phone",
        layer="notification", type="device.notice", conversation_id="room",
        payload={"text": name}, expires_at=expires, wake_policy=policy,
    ))
    assert receipt.job_id is not None
    return receipt.job_id


@pytest.mark.parametrize("version", [55, 56, SCHEMA_VERSION])
def test_pending_inbox_index_and_upgrade_preserve_delivery(tmp_path: Path, version: int) -> None:
    path = tmp_path / "events.sqlite3"
    with SQLiteStore(path) as store:
        _start(store)
        for text in ("a", "b", "c"):
            run_id = _notify(store, text)
            assert store.sessions.claim_next() is not None
            messages = (*store.sessions.get_run_messages(run_id), AssistantMessage(text))
            assert store.sessions.finish_reply_attempt(run_id, messages=messages, response=text)
        first, _, _ = store.outputs.pending_outputs()
        store.outputs.mark_output_delivered(first.output_id)
        db = store._connection
        if version == 55:
            db.execute("ALTER TABLE perception_agent_state DROP COLUMN trigger_cutoff_utc")
        if version < 57:
            db.execute("DROP INDEX outputs_pending_device")
        db.execute(f"PRAGMA user_version={version}")

    with SQLiteStore(path) as upgraded:
        db = upgraded._connection
        assert db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert upgraded.outputs.get_output(first.output_id).status == "delivered"
        pending = upgraded.outputs.list_outputs(
            user_id="user", conversation_id="room", status="pending", device_id="phone"
        )
        assert [row.text for row in pending] == ["b", "c"]
        plan = db.execute(
            "EXPLAIN QUERY PLAN SELECT * FROM outputs WHERE user_id=? AND conversation_id=? "
            "AND status=? AND device_id=? ORDER BY seq LIMIT ?",
            ("user", "room", "pending", "phone", 100),
        ).fetchall()
        assert any("outputs_pending_device" in row["detail"] for row in plan)


def test_upgrade_rolls_back_all_steps_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "events.sqlite3"
    with SQLiteStore(path) as store:
        db = store._connection
        db.execute("ALTER TABLE perception_agent_state DROP COLUMN trigger_cutoff_utc")
        db.execute("DROP INDEX outputs_pending_device")
        db.execute("PRAGMA user_version=55")

    def fail_upgrade(connection: sqlite3.Connection) -> None:
        connection.execute("SELECT trigger_cutoff_utc FROM perception_agent_state")
        raise sqlite3.OperationalError("cannot create index")

    monkeypatch.setitem(schema._UPGRADES, 56, fail_upgrade)
    with pytest.raises(sqlite3.OperationalError, match="cannot create index"):
        SQLiteStore(path)
    with closing(sqlite3.connect(path)) as restored:
        assert restored.execute("PRAGMA user_version").fetchone()[0] == 55
        columns = restored.execute("PRAGMA table_info(perception_agent_state)")
        assert "trigger_cutoff_utc" not in {row[1] for row in columns}


def test_idle_polls_avoid_writer_lock_and_dispatch_due_schedule(tmp_path: Path) -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    with SQLiteStore(clock=lambda: now, records_storage_path=tmp_path) as store:
        _start(store)
        due = now + timedelta(seconds=1)
        store.schedules.create_schedule(
            user_id="user", conversation_id="room", title="test", trigger_at=due
        )
        _notify(store, "optional", policy="piggyback")
        queries: list[str] = []
        store._connection.set_trace_callback(queries.append)
        assert store.schedules.dispatch_due_schedules(owner_id="owner") == 0
        assert store.sessions.expire_unread_jobs() == 0
        assert store.sessions.claim_next(expire_unread=False) is None
        store._connection.set_trace_callback(None)
        assert not any(query.startswith("BEGIN IMMEDIATE") for query in queries)
        now = due
        assert store.schedules.dispatch_due_schedules(owner_id="owner") == 1
        assert store.sessions.claim_next(["room"]) is None
        job = store.sessions.claim_next()
        assert job and store.get_event(job.event_id).type == "schedule.due"
        _notify(store, "busy")
        assert store.sessions.claim_next() is None
        assert store.schedules.dispatch_due_schedules(owner_id="owner") == 0


def test_idle_checks_reject_expired_scheduler(tmp_path: Path) -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    with SQLiteStore(clock=lambda: now, records_storage_path=tmp_path) as store:
        _start(store)
        now += timedelta(seconds=30)
        with pytest.raises(SchedulerBusyError):
            store.sessions.expire_unread_jobs()
        with pytest.raises(SchedulerBusyError):
            store.sessions.claim_next()


@pytest.mark.parametrize("standalone", [True, False])
def test_claim_rechecks_expiry_under_writer_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, standalone: bool,
) -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    with SQLiteStore(clock=lambda: now, records_storage_path=tmp_path) as store:
        _start(store)
        deadline = now + timedelta(seconds=1)
        job_id = _notify(store, "late", expires=deadline)
        transaction = store._transaction

        @contextmanager
        def delayed_writer() -> Iterator[None]:
            nonlocal now
            now = deadline
            with transaction():
                yield

        monkeypatch.setattr(store, "_transaction", delayed_writer)
        assert store.sessions.claim_next(expire_unread=False) is None
        assert store.sessions.get_job(job_id).status == "queued"
        if standalone:
            assert store.sessions.expire_unread_jobs() == 1
        else:
            assert store.sessions.claim_next() is None
        assert store.sessions.get_job(job_id).status == "expired"
        assert store.sessions.expire_unread_jobs() == 0


@pytest.mark.parametrize("takeover", [False, True], ids=["higher-priority", "new-lease"])
def test_claim_rechecks_after_concurrent_write(tmp_path: Path, takeover: bool) -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    path = tmp_path / "events.sqlite3"
    with (
        SQLiteStore(path, clock=lambda: now) as store,
        SQLiteStore(path, clock=lambda: now) as peer,
        pytest.MonkeyPatch.context() as monkeypatch,
    ):
        _start(store)
        first = _notify(store, "first", policy="when_idle")
        transaction = store._transaction
        urgent: str | None = None

        @contextmanager
        def delayed_writer() -> Iterator[None]:
            nonlocal now, urgent
            if takeover:
                now += timedelta(seconds=30)
                peer.sessions.acquire_scheduler("successor")
            else:
                urgent = _notify(peer, "urgent")
            with transaction():
                yield

        monkeypatch.setattr(store, "_transaction", delayed_writer)
        if takeover:
            with pytest.raises(SchedulerBusyError):
                store.sessions.claim_next(owner_id="owner")
        else:
            job = store.sessions.claim_next(owner_id="owner")
            assert job and job.job_id == urgent
        assert store.sessions.get_job(first).status == "queued"
