"""Old support data remains readable without reactivating retired work."""

import json
import sqlite3
from hashlib import sha256
from pathlib import Path

from purin.config.models import SupportAgentSettings
from purin.events.storage.schema import SCHEMA_VERSION, SchemaManager
from purin.events.storage.sqlite import SQLiteStore


def test_remove_internal_tasks_preserves_messages_and_inbox(tmp_path: Path) -> None:
    path = tmp_path / "v64.db"
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA foreign_keys=ON")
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
            PRAGMA user_version=64;
            INSERT INTO conversations VALUES('room','u');
            INSERT INTO support_focus VALUES('f','u','room',1,'Internal','general','test',
                'inferred','[]','look','finish','active',NULL,NULL,4000000000,1);
            INSERT INTO support_focus VALUES('old','u','room',1,'Stopped','general','test',
                'inferred','[]','look','finish','paused','user',NULL,4000000000,1);
            INSERT INTO support_candidates(id,user_id,room,focus_id,kind,ready,expires,state,reason)
                VALUES('pending','u','room','f','capture',1,4000000000,'pending','request');
            INSERT INTO user_followups VALUES('card','u','room','f','Title','Next','paused',
                4,1,NULL,0);
        """)
        db.execute(
            "INSERT INTO user_materials VALUES('m','u','room','f','a.md','Summary',?,?,"
            "1,NULL,3,1,1,0)",
            (b"Body", sha256(b"Body").hexdigest()),
        )
        for key in ("f", "old"):
            env = json.dumps(
                {
                    "topic": "test",
                    "wake_policy": "piggyback",
                    "payload": {
                        "focus_id": key,
                        "task_id": key,
                        "support_id": key,
                        "prepared": "ok",
                    },
                }
            )
            db.execute(
                "INSERT INTO support_handoffs(id,user_id,room,focus_id,epoch,envelope,state,"
                "ready,expires,created) VALUES(?,'u','room',?,0,?,'pending',1,4000000000,1)",
                (key, key, env),
            )
    db.close()
    with SQLiteStore(path) as store:
        r = store.support
        assert r.fetch("PRAGMA user_version")[0] == SCHEMA_VERSION
        assert not r.rows("PRAGMA foreign_key_check")
        assert not r.rows("SELECT 1 FROM sqlite_schema WHERE sql LIKE '%focus_id%'")
        assert not r.rows("PRAGMA table_info(support_focus)")
        assert not r.rows("PRAGMA table_info(support_handoffs)")
        assert (
            r.fetch("SELECT count(*) FROM legacy_support_handoffs WHERE state='cancelled'")[0] == 2
        )
        assert r.fetch("SELECT state FROM support_candidates WHERE id='pending'")[0] == "cancelled"
        r.configure(SupportAgentSettings(), {"u"})
        assert not store.list_events("notification", user_id="u")
        file = store.for_you.entry("u", "room", "m")
        assert file["read"] and file["archived"] and file["version"] == 3
        assert file["content"] == "Body"
        store.for_you.change_followup("u", "room", "card", 4, "resume")
        assert store.for_you.entry("u", "room", "card")["version"] == 5
    with SQLiteStore(path) as reopened:
        assert not reopened.support.rows("PRAGMA table_info(support_focus)")
        assert reopened.for_you.entry("u", "room", "card")["status"] == "active"


def test_v66_expires_only_retired_jobs_and_preserves_discovery(tmp_path: Path) -> None:
    from datetime import UTC, datetime

    from purin.events.core.types import Device, EventInput
    from purin.events.storage.codec import encode_json

    path = tmp_path / "v66"
    cfg = SupportAgentSettings()
    with SQLiteStore(path) as store:
        store.register_device(Device(device_id="reader", user_id="u"))
        store.register_conversation("room", "u")
        r = store.support
        r.configure(cfg, {"u"})
        prior = r.state("u")
        policy = json.loads(prior["config"]) + [["piggyback", "when_idle"]]
        r.db.execute("UPDATE support_state SET config=?", (encode_json(policy),))
        pending = r.enqueue("u", "room", "discovery", "check", r.now(), r.now() + 3600)
        jobs = [
            store.append(
                EventInput(
                    device_id="reader",
                    conversation_id="room",
                    layer="notification",
                    type=kind,
                    producer_event_id=kind,
                    occurred_at=datetime.now(UTC),
                    payload={"text": "existing"},
                    wake_policy="piggyback",
                )
            ).job_id
            for kind in ("support.handoff", "other")
        ]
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
        for table in ("actions", "artifacts", "handoffs"):
            r.db.execute(f"ALTER TABLE support_{table} DROP COLUMN focus_id")
        r.db.executescript("""
            ALTER TABLE support_handoffs DROP COLUMN parent;
            ALTER TABLE schedules ADD COLUMN origin_support_id TEXT;
            PRAGMA user_version=66;
        """)
        r.db.execute(
            "INSERT INTO support_handoffs(id,user_id,room,epoch,envelope,state,"
            "ready,expires,created,job_id) VALUES('old','u','room',0,'{}','queued',"
            "1,4000000000,1,?)",
            (jobs[0],),
        )
    with SQLiteStore(path) as store:
        r = store.support
        r.configure(cfg, {"u"})
        assert r.state("u")["policy_epoch"] == prior["policy_epoch"]
        assert r.fetch("SELECT state FROM support_candidates WHERE id=?", pending)[0] == "pending"
        assert r.fetch("SELECT state FROM legacy_support_handoffs")[0] == "cancelled"
        assert [r.fetch("SELECT status FROM dispatch_jobs WHERE job_id=?", j)[0] for j in jobs] == [
            "expired",
            "queued",
        ]
        assert len(store.sessions.pending_piggyback_messages("room", "u")) == 1
        assert not r.rows("PRAGMA foreign_key_check")
