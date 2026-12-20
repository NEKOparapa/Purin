"""Only fresh evidence can wake automatic discovery, independent of follow-up work."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from purin.config.models import SupportAgentSettings
from purin.events.storage.sqlite import SQLiteStore

START = datetime(2026, 12, 16, 2, tzinfo=UTC)  # 10:00 Asia/Shanghai


def scan(store: SQLiteStore) -> list[tuple[str, str]]:
    r = store.support
    with store._transaction():
        r.discovery.scan("u")
    return [
        (row["room"], row["kind"])
        for row in r.rows(
            "SELECT room,kind FROM support_candidates WHERE state='pending' ORDER BY rowid"
        )
    ]


def test_discovery_coalesces_and_remembers_what_the_last_run_saw(tmp_path: Path) -> None:
    now = START
    cfg = SupportAgentSettings(allow_perception=True)
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(cfg, {"u"})
        r.signal("u", "chat", "conversation.settled", "event:1", r.now())
        r.signal("u", "chat", "desktop.window_span", "activity:2", r.now())
        now += timedelta(hours=4, seconds=-1)
        assert scan(store) == []
        now += timedelta(seconds=1)
        assert scan(store) == [("chat", "discovery")]
        now += timedelta(minutes=5)
        r.signal("u", "chat", "conversation.settled", "event:3", r.now())
        assert scan(store) == [("chat", "discovery")]
        # Input arriving while the job waited was included in its starting context.
        now += timedelta(minutes=5)
        r.db.execute(
            "INSERT INTO agent_runs(id,user_id,agent,channel,started_at) "
            "VALUES(1,'u','support','chat',?)",
            (now.isoformat(),),
        )
        r.db.execute("UPDATE support_candidates SET state='completed',run_id=1")

    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        store.support.configure(cfg, {"u"})
        now += timedelta(hours=4)
        assert scan(store) == []
        now += timedelta(hours=12)  # Past 06:00 the next day.
        assert scan(store) == []


def test_rooms_do_not_share_evidence_or_cooldowns(tmp_path: Path) -> None:
    now = START
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        store.register_conversation("a", "u")
        store.register_conversation("b", "u")
        r = store.support
        r.configure(SupportAgentSettings(allow_perception=True), {"u"})
        r.signal("u", None, "desktop.window_span", "activity:1", r.now())
        now += timedelta(hours=4)
        assert scan(store) == []
        r.signal("u", "a", "conversation.settled", "event:2", r.now())
        now += timedelta(seconds=89)
        assert scan(store) == []
        now += timedelta(seconds=1)
        assert scan(store) == [("a", "discovery")]
        r.db.execute("UPDATE support_candidates SET state='completed'")
        now += timedelta(minutes=1)
        r.signal("u", "a", "conversation.settled", "event:3", r.now())
        r.signal("u", "b", "desktop.window_span", "activity:4", r.now())
        now += timedelta(seconds=29)
        assert scan(store) == []
        now += timedelta(seconds=1)
        assert scan(store) == [("b", "discovery")]
        r.db.execute("UPDATE support_candidates SET state='completed'")
        now += timedelta(hours=4, seconds=-90)
        r.enqueue("u", "a", "review", "review", r.now(), r.now() + 300)
        assert scan(store) == [("a", "review"), ("a", "discovery")]


def test_only_current_authorized_evidence_counts(tmp_path: Path) -> None:
    now = START
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        store.register_conversation("a", "u")
        r = store.support
        r.configure(SupportAgentSettings(allow_perception=True), {"u"})
        r.signal("u", "a", "reader.progress", "activity:1", r.now() - 1)
        r.signal("u", "a", "reader.progress", "activity:2", r.now(), until=r.now() + 60)
        r.signal("u", "a", "mobile.location", "activity:3", r.now())
        r.signal("u", "a", "schedule.due", "schedule:4", r.now())
        r.signal("u", "a", "camera.presence_span", "activity:5", r.now())
        now += timedelta(hours=4)
        assert scan(store) == []
        r.signal("u", None, "desktop.window_span", "activity:6", r.now())
        now += timedelta(seconds=30)
        assert scan(store) == [("a", "discovery")]


def test_old_patrol_cannot_bypass_or_block_discovery(tmp_path: Path) -> None:
    now = START
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(SupportAgentSettings(), {"u"})
        # A schedule stored before upgrading should no longer affect the clock.
        r.db.execute(
            "UPDATE support_state SET patrol=? WHERE user_id='u'",
            ('{"times":["14:30"],"weekdays":[3]}',),
        )
        now += timedelta(minutes=1)
        r.signal("u", "chat", "conversation.settled", "event:1", r.now())
        now = START + timedelta(hours=4)
        assert scan(store) == [("chat", "discovery")]
        r.db.execute("UPDATE support_candidates SET state='completed'")
        now += timedelta(minutes=25)
        r.signal("u", "chat", "conversation.settled", "event:2", r.now())
        now += timedelta(minutes=5)
        assert scan(store) == []  # Wednesday 14:30, only half an hour after discovery.
        now += timedelta(hours=3, minutes=30)
        assert scan(store) == [("chat", "discovery")]
        r.db.execute("UPDATE support_candidates SET state='completed'")
        now += timedelta(minutes=1)
        r.signal("u", "chat", "conversation.settled", "event:3", r.now())
        now += timedelta(days=1)  # Thursday was outside the scheduled weekdays.
        assert scan(store) == [("chat", "discovery")]


def test_no_daily_wakeup_for_pending_schedule(tmp_path: Path) -> None:
    now = START
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(SupportAgentSettings(), {"u"})
        store.schedules.create_schedule(
            user_id="u", conversation_id="chat", title="later", trigger_at=now + timedelta(days=2)
        )
        now += timedelta(hours=20)  # 06:00, with no new dialogue or perception.
        assert scan(store) == []
        now += timedelta(hours=4)
        assert scan(store) == []


def test_expired_data_is_cleaned_without_a_model_wakeup(tmp_path: Path) -> None:
    now = START
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(SupportAgentSettings(), {"u"})
        r.signal("u", "chat", "conversation.settled", "event:1", r.now())
        assert scan(store) == []
        now += timedelta(days=16)
        r.signal("u", "chat", "schedule.due", "schedule:2", r.now())
        assert scan(store) == []
        assert not r.one("SELECT 1 FROM support_signals")


@pytest.mark.parametrize("mode", ["observe", "paused", "disabled", "perception_off"])
def test_discovery_respects_permissions_and_pause(tmp_path: Path, mode: str) -> None:
    now = START
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(
            SupportAgentSettings(
                enabled=mode != "disabled",
                mode="observe" if mode == "observe" else "proactive",
                allow_perception=mode != "perception_off",
            ),
            {"u"},
        )
        r.signal("u", "chat", "desktop.window_span", "activity:1", r.now())
        if mode == "paused":
            r.db.execute("UPDATE support_state SET paused=1")
        if mode == "disabled":
            assert not r.rows("SELECT * FROM support_signals")
            return
        now += timedelta(hours=4)
        assert scan(store) == []


def test_receipts_do_not_fall_back_to_the_first_room(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: START) as store:
        store.register_conversation("a", "u")
        store.register_conversation("b", "u")
        r = store.support
        r.configure(SupportAgentSettings(), {"u"})
        r.db.execute(
            "INSERT INTO agent_runs(id,user_id,agent,channel,started_at) "
            "VALUES(1,'u','support','chat',?)",
            (START.isoformat(),),
        )
        r.db.executemany(
            "INSERT INTO agent_tool_receipts(origin_run_id,content) VALUES(1,?)",
            [("{}",), ('{"conversation_id":"unknown"}',), ('{"conversation_id":"b"}',)],
        )
        assert scan(store) == [("b", "receipt")]
        with store.agent_runs.track("u", "support", "review") as review:
            assert review.pending_tool_receipts("a") == ("a", ())
        with store.agent_runs.track("u", "support", "receipt") as receipt:
            assert receipt.pending_tool_receipts("b") == ("b", ('{"conversation_id":"b"}',))
        assert (
            r.fetch("SELECT count(*) FROM agent_tool_receipts WHERE delivered_to IS NULL")[0] == 2
        )
