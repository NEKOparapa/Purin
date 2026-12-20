"""The main and support agents share the user's conversation inbox."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from purin.agent import Tool, ToolContext, ToolResult
from purin.agent.tools.support import SupportSession
from purin.agent.tools.user_inbox import create_user_inbox_tools
from purin.config.models import SupportAgentSettings
from purin.events.core.types import Device, EventInput
from purin.events.storage.schema import SCHEMA_VERSION
from purin.events.storage.sqlite import SQLiteStore

NOW = datetime(2026, 12, 19, 10, tzinfo=UTC)
type Tools = tuple[Tool[Any], ...]


def call(tools: Tools, tool_name: str, *, run_id: str | None = None, **args: Any) -> Any:
    tool = next(t for t in tools if t.name == tool_name)

    async def execute() -> ToolResult:
        validated = tool.parameters.model_validate(args, strict=True)
        return await tool.execute(validated, ToolContext("c", 1, run_id))

    result = asyncio.run(execute())
    if result.is_error:
        raise ValueError(result.content)
    return json.loads(result.content)


def test_shared_tools_immediate_edits_and_user_state() -> None:
    with SQLiteStore(clock=lambda: NOW) as store:
        store.register_conversation("room", "u")
        main = create_user_inbox_tools(store, "u", "room")
        assert {t.name for t in main} == {"user_inbox_write", "user_inbox_read", "user_inbox_edit"}
        assert not store.support.users
        paper = call(
            main, "user_inbox_write", name="math.md", summary="Algebra", content="x" * 8001
        )
        mid = paper["id"]
        assert not paper["staged"] and paper["version"] == 1
        assert not store.support.rows("PRAGMA table_info(support_artifacts)")
        store.support.configure(SupportAgentSettings(enabled=True, mode="prepare_only"), {"u"})

        def worker() -> SupportSession:
            r = store.support
            return SupportSession(r, "u", "room", r.state("u")["policy_epoch"])

        stage = worker()
        tools = stage.tools()
        assert {t.name for t in main} <= {t.name for t in tools}
        first = call(tools, "user_inbox_read", id=mid)
        assert first["next_offset"] == 8000 and not first["read"]
        assert call(tools, "user_inbox_read", id=mid, max_chars=5)["content"] == "xxxxx"
        assert call(tools, "user_inbox_read", id=mid, offset=8000)["content"] == "x"
        assert not store.for_you.overview("u", "room")["materials"][0]["read"]
        call(tools, "user_inbox_edit", id=mid, expected_version=1, content="y")
        second = call(tools, "user_inbox_write", name="two.txt", summary="Two", content="2")
        assert not second["staged"]
        call(tools, "user_inbox_edit", id=second["id"], expected_version=1, summary="Second")
        assert call(tools, "user_inbox_read", id=second["id"])["summary"] == "Second"
        assert call(main, "user_inbox_read")["total"] == 2
        assert call(main, "user_inbox_read", id=mid)["content"] == "y"
        with store._transaction():
            stage.commit()
        assert call(main, "user_inbox_read", id=mid)["content"] == "y"
        assert call(main, "user_inbox_read", id=second["id"])["version"] == 2
        assert store.for_you.material("u", "room", mid, "read") == {"content": "y"}
        store.for_you.material("u", "room", mid, "archive")
        assert call(main, "user_inbox_read", view="archived")["materials"][0]["id"] == mid

        stale = worker()
        call(stale.tools(), "user_inbox_write", name="extra.md", summary="Extra", content="3")
        with pytest.raises(ValueError, match="已归档"):
            call(stale.tools(), "user_inbox_edit", id=mid, expected_version=2, content="old")
        call(main, "user_inbox_edit", id=second["id"], expected_version=2, content="new")
        with pytest.raises(ValueError, match="VERSION_CONFLICT"):
            call(
                stale.tools(), "user_inbox_edit", id=second["id"], expected_version=2, content="old"
            )
        assert call(main, "user_inbox_read")["total"] == 2
        assert call(main, "user_inbox_read", id=second["id"])["content"] == "new"
        call(main, "user_inbox_edit", id=mid, expected_version=2, summary="Final")
        saved = call(main, "user_inbox_read", id=mid)
        assert saved["version"] == 3 and saved["summary"] == "Final" and saved["content"] == "y"
        assert saved["read"] and saved["archived"] and saved["expires_at"] is None


def test_tools_scope_expiry_and_input_validation() -> None:
    now = NOW
    with SQLiteStore(clock=lambda: now) as store:
        store.register_conversation("room", "u")
        store.register_conversation("other", "u")
        store.register_conversation("private", "v")
        tools = create_user_inbox_tools(store, "u", "room")
        fields = dict(name="note.md", summary="News", content="Note")
        with pytest.raises(ValidationError):
            call(tools, "user_inbox_write", **fields, user_id="v")
        with pytest.raises(ValidationError):
            call(tools, "user_inbox_write", **fields, expires_at="2026-12-19T10:05:00")
        with pytest.raises(ValueError, match="64 KiB"):
            call(tools, "user_inbox_write", name="large.md", summary="Large", content="大" * 22000)
        mid = call(
            tools,
            "user_inbox_write",
            **fields,
            expires_at=(now + timedelta(minutes=1)).isoformat(),
        )["id"]
        with pytest.raises(ValueError, match="credential"):
            call(tools, "user_inbox_edit", id=mid, expected_version=1, content="password: abc")
        for user, room in (("v", "private"), ("u", "other"), ("v", "room")):
            other = create_user_inbox_tools(store, user, room)
            assert not call(other, "user_inbox_read")["total"]
            with pytest.raises(ValueError, match="NOT_FOUND"):
                call(other, "user_inbox_read", id=mid)
            with pytest.raises(ValueError, match="NOT_FOUND"):
                call(other, "user_inbox_edit", id=mid, expected_version=1, content="oops")
        assert call(tools, "user_inbox_read", id=mid)["content"] == "Note"
        now += timedelta(minutes=1)
        assert not call(tools, "user_inbox_read")["total"]
        with pytest.raises(ValueError, match="NOT_FOUND"):
            call(tools, "user_inbox_edit", id=mid, expected_version=1, content="expired")


def test_independent_followup_needs_user_request_and_respects_pause() -> None:
    with SQLiteStore(clock=lambda: NOW) as store:
        store.register_conversation("room", "u")
        store.register_device(Device(device_id="phone", user_id="u"))
        store.sessions.acquire_scheduler("owner")
        main = create_user_inbox_tools(store, "u", "room")
        fields = dict(kind="followup", title="Reading", next_step="Chapter 1")
        with pytest.raises(ValueError, match="event:ID"):
            call(main, "user_inbox_write", **fields)
        store.append(
            EventInput(
                producer_event_id="learn",
                device_id="phone",
                conversation_id="room",
                layer="conversation",
                type="user.message",
                payload={"text": "Track my reading"},
            )
        )
        job = store.sessions.claim_next()
        assert job
        fid = call(main, "user_inbox_write", run_id=job.job_id, **fields)["id"]
        assert not store.support.rows("PRAGMA table_info(support_focus)")
        assert call(main, "user_inbox_read", view="focuses")["focuses"][0]["standalone"]
        store.for_you.change_followup("u", "room", fid, 1, "pause")
        with pytest.raises(ValueError, match="USER_LOCKED"):
            call(main, "user_inbox_edit", id=fid, expected_version=2, title="Ignore")
        store.for_you.change_followup("u", "room", fid, 2, "resume")
        call(main, "user_inbox_edit", id=fid, expected_version=3, next_step="Chapter 2")
        assert call(main, "user_inbox_read", id=fid)["next_step"] == "Chapter 2"


def test_v61_upgrade_retains_entries_and_versions(tmp_path: Path) -> None:
    path = tmp_path / "legacy"
    with SQLiteStore(path, clock=lambda: NOW) as store:
        store.register_conversation("room", "u")
        store._connection.executescript("""
            DROP TABLE user_materials;
            DROP TABLE user_followups;
            CREATE TABLE user_materials(
                id TEXT PRIMARY KEY,user_id TEXT,conversation_id TEXT,source_focus_id TEXT,
                name TEXT,summary TEXT,data BLOB,digest TEXT,created_at REAL,
                expires_at REAL NOT NULL,read_at REAL,archived INTEGER DEFAULT 0,
                blocked INTEGER DEFAULT 0);
            CREATE INDEX user_materials_inbox ON user_materials(user_id,conversation_id);
            CREATE TABLE user_followups(
                id TEXT PRIMARY KEY,user_id TEXT,conversation_id TEXT,source_focus_id TEXT NOT NULL,
                title TEXT,next_step TEXT,status TEXT,version INTEGER,updated_at REAL,
                expires_at REAL NOT NULL,blocked INTEGER);
            CREATE INDEX user_followups_inbox ON user_followups(user_id,conversation_id);
            INSERT INTO user_followups VALUES(
                'f','u','room','src','title','step','paused',7,1,2000000000,0);
            PRAGMA user_version=61;
        """)
        mid = store.for_you.deliver_material(
            "u",
            "room",
            name="old.txt",
            summary="Old",
            content="Body",
            expires_at=2000000000,
        )
        store.for_you.material("u", "room", mid, "read")
        store.for_you.material("u", "room", mid, "archive")
    with SQLiteStore(path, clock=lambda: NOW) as store:
        assert store._connection.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert not store._connection.execute("PRAGMA foreign_key_check").fetchall()
        old = store.for_you.entry("u", "room", mid)
        assert old["read"] and old["archived"] and old["version"] == 1 and old["content"] == "Body"
        card = store.for_you.entry("u", "room", "f")
        assert card["version"] == 7 and card["status"] == "paused"
        store.for_you.deliver_material("u", "room", name="new.txt", summary="New", content="New")
