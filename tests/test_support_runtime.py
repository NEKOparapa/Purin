"""Local support work runs until completion, cancellation, or an actual failure."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from purin.agent import (
    AgentRunner,
    AssistantMessage,
    MaxTurnsExceeded,
    Tool,
    ToolCall,
    ToolResult,
    ToolResultMessage,
)
from purin.agent.core.balance import BalanceAwareModel, BalancePausedError
from purin.agent.tools.builtin import create_builtin_tools
from purin.agent.tools.connectors.mcp import McpRequest
from purin.agent.workspace import Workspaces
from purin.config.api_keys import APIKeyRegistry
from purin.config.models import AppConfig, SupportAgentSettings
from purin.events.core.types import Device, EventInput
from purin.events.runtime.support_worker import SUPPORT_SYSTEM_PROMPT, SupportWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


@pytest.fixture
def support(tmp_path):
    now = datetime(2026, 12, 23, 4, tzinfo=UTC)

    def advance(seconds):
        nonlocal now
        now += timedelta(seconds=seconds)

    legacy = SupportAgentSettings.model_validate(
        {
            "max_turns": 1,
            "model_timeout": 0.001,
            "tool_timeout": 0.001,
            "max_concurrency": 1,
            "max_rules": 1,
        }
    )
    assert legacy == SupportAgentSettings()
    vault = MemoryVault(tmp_path / "user")
    vault.initialize()
    vault.initialize_support_plan()
    with SQLiteStore(clock=lambda: now, records_storage_path=tmp_path / "records") as db:
        db.register_device(Device(device_id="pc", user_id="u"))
        db.register_conversation("room", "u")
        db.support.configure(legacy, {"u"})
        db.sessions.acquire_scheduler("owner", lease_seconds=86_400)
        yield db, vault, advance


def test_support_runs_past_turn_and_start_limits(support):
    db, vault, advance = support
    for i in range(22):
        db.schedules.create_schedule(
            user_id="u",
            conversation_id="room",
            title=f"任务{i}",
            trigger_at=db.now_utc() + timedelta(seconds=1, days=i),
            created_by="support",
            recipient="support",
        )
    advance(1)
    assert db.schedules.dispatch_due_schedules(owner_id="owner") == 1
    prompts = []

    class Model:
        async def stream(self, context):
            prompts.append(context.system_prompt)
            turn = len(prompts)
            if turn == 1:
                await asyncio.sleep(0.01)
            else:
                assert isinstance(context.messages[-1], ToolResultMessage)
                assert not context.messages[-1].is_error
            if turn == 17:
                advance(7200)
                db.append(
                    EventInput(
                        device_id="pc",
                        producer_event_id="unrelated",
                        layer="conversation",
                        conversation_id="room",
                        type="user.message",
                        payload={"text": "继续聊天"},
                    )
                )
            if turn > 32:
                yield AssistantMessage("完成")
                return
            call = (
                ToolCall(str(turn), "memory_write", {"path": "support/plan.md", "content": "完成"})
                if turn == 32
                else ToolCall(str(turn), "memory_read", {"path": "support/plan.md"})
            )
            yield AssistantMessage(tool_calls=(call,), finish_reason="tool_calls")

    worker = SupportWorker(db, {"u": vault}, Model())
    asyncio.run(worker.work("u", owner_id="owner"))
    assert prompts == [SUPPORT_SYSTEM_PROMPT] * 33
    assert db.support.count("u", "requests") == 33
    assert db.support.fetch("SELECT state FROM support_candidates")[0] == "completed"
    assert vault.read_text("support/plan.md") == "完成"


def test_daily_wakes_without_activity_once_per_account(support, tmp_path):
    db, vault, advance = support
    db.register_conversation("main", "u")
    db.register_conversation("another", "u")
    captured = []

    class Model:
        async def stream(self, context):
            assert str(tmp_path / "workspaces" / "u" / "support") in context.system_prompt
            captured.append(context.messages[0].text)
            yield AssistantMessage("OK")

    async def run():
        worker = SupportWorker(db, {"u": vault}, Model())
        worker.workspaces = Workspaces(tmp_path / "workspaces")
        # The fixture starts at 12:00 in Shanghai. No activity is needed.
        for elapsed, clock in [(8 * 3600, "20:00"), (12 * 3600, "08:00")]:
            advance(elapsed - 1)
            assert await worker.scan("u", owner_id="owner") == 1
            assert worker.health()["pending_candidates"] == 0
            advance(1)
            await worker.scan("u", owner_id="owner")
            await worker.scan("u", owner_id="owner")
            assert worker.health()["pending_candidates"] == 1
            await worker.work("u", owner_id="owner")
            assert clock + " 定时唤醒" in captured[-1]
            await worker.scan("u", owner_id="owner")
            assert worker.health()["pending_candidates"] == 0
        assert len(captured) == 2
        assert [
            tuple(row)
            for row in db.support.rows("SELECT room,kind FROM support_candidates ORDER BY rowid")
        ] == [("main", "timer")] * 2

    asyncio.run(run())


def test_timer_keeps_its_place_over_restart_and_skips_missed_slots(tmp_path):
    now = datetime(2026, 12, 23, 8, 0, 5, tzinfo=UTC)
    cfg = SupportAgentSettings()

    def store():
        db = SQLiteStore(tmp_path / "events.db", clock=lambda: now, timezone="UTC")
        db.support.configure(cfg, {"u"})
        return db

    with store() as db:
        db.register_conversation("room", "u")
        with db._transaction():
            db.support.scan("u")
        assert db.support.fetch("SELECT count(*) FROM support_candidates")[0] == 1
    with store() as db:
        with db._transaction():
            db.support.scan("u")
        assert db.support.fetch("SELECT count(*) FROM support_candidates")[0] == 1
        assert (
            db.support.state("u")["next_wake"] == datetime(2026, 12, 23, 20, tzinfo=UTC).timestamp()
        )
        now += timedelta(days=2, hours=1)
        with db._transaction():
            db.support.scan("u")
        assert db.support.fetch("SELECT count(*) FROM support_candidates")[0] == 1
        assert (
            db.support.state("u")["next_wake"] == datetime(2026, 12, 25, 20, tzinfo=UTC).timestamp()
        )


def test_timer_config_and_pause_do_not_create_activity_wakes(support):
    db, vault, advance = support
    settings = SupportAgentSettings.model_validate(
        {
            "wake_times": ["21:30", "19:00"],
            "allow_perception": True,
            "merge_seconds": 0,
            "dialogue_delay": 0,
        }
    )
    assert settings.wake_times == ["19:00", "21:30"]
    for invalid in [[], ["24:00"], ["8:00"], ["08:00", "08:00"]]:
        with pytest.raises(ValueError):
            SupportAgentSettings(wake_times=invalid)
    db.support.configure(settings, {"u"})
    db.append(
        EventInput(
            device_id="pc",
            producer_event_id="activity",
            layer="perception",
            type="state.observed",
            conversation_id="room",
            payload={
                "subject": "device:pc",
                "state_key": "desktop.window_span",
                "value": {"foreground_app": "editor", "duration_seconds": 30},
            },
        )
    )
    advance(5 * 3600)
    with db._transaction():
        db.support.scan("u")
    assert db.support.fetch("SELECT count(*) FROM support_candidates")[0] == 0
    db.support.db.execute("UPDATE support_state SET paused=1 WHERE user_id='u'")
    advance(2 * 3600)
    with db._transaction():
        db.support.scan("u")
    assert db.support.fetch("SELECT count(*) FROM support_candidates")[0] == 0
    db.support.db.execute("UPDATE support_state SET paused=0 WHERE user_id='u'")
    advance(2 * 3600 + 30 * 60)
    with db._transaction():
        db.support.scan("u")
    assert db.support.fetch("SELECT reason FROM support_candidates")[0] == "每日 21:30 定时唤醒"
    db.support.configure(SupportAgentSettings(mode="observe"), {"u"})
    assert db.support.state("u")["next_wake"] is None


def test_retry_after_three_failures_and_stop_on_cancel(support):
    db, vault, advance = support
    key = db.support.enqueue("u", "room", "timer", "检查", db.support.now(), db.support.now() + 600)

    class Model:
        calls = 0

        async def stream(self, context):
            self.calls += 1
            if self.calls <= 3:
                raise ConnectionError("test")
            db.support.cancel("u")
            yield AssistantMessage(
                tool_calls=(
                    ToolCall(
                        "write", "memory_write", {"path": "support/blocked.md", "content": "no"}
                    ),
                ),
                finish_reason="tool_calls",
            )

    async def run():
        worker = SupportWorker(db, {"u": vault}, Model())
        for delay in [5, 10, 20]:
            with pytest.raises(ConnectionError):
                await worker.work("u", owner_id="owner")
            advance(delay)
        with pytest.raises(ValueError, match="stale support run"):
            await worker.work("u", owner_id="owner")
        assert db.support.fetch("SELECT state FROM support_candidates WHERE id=?", key)[0] == (
            "cancelled"
        )
        assert not (vault.root / "support/blocked.md").exists()

    asyncio.run(run())


@pytest.mark.parametrize(
    ("call", "expected"),
    [
        (ToolCall("1", "memory_write", {"path": "support/plan.md", "content": "done"}), "failed"),
        (ToolCall("2", "Mcp", {"action": "search", "query": "example"}), "pending"),
        (ToolCall("4", "read", {"path": "task.txt"}), "pending"),
        (ToolCall("5", "write", {"path": "task.txt", "content": "done"}), "failed"),
        (ToolCall("6", "edit", {
            "path": "task.txt", "edits": [{"old_text": "start", "new_text": "done"}],
        }), "failed"),
        (ToolCall("7", "exec", {"command": "echo done"}), "failed"),
        (
            ToolCall(
                "3", "Mcp", {"action": "call", "provider": "test", "tool": "send", "args": {}}
            ),
            "failed",
        ),
    ],
)
def test_retry_does_not_replay_possible_side_effects(support, call, expected, tmp_path):
    db, vault, _ = support
    key = db.support.enqueue("u", "room", "timer", "检查", db.support.now(), db.support.now() + 600)

    async def execute(request, ctx):
        return ToolResult("OK")

    class Model:
        async def stream(self, context):
            if isinstance(context.messages[-1], ToolResultMessage):
                assert not context.messages[-1].is_error
                raise ConnectionError("after tool")
            yield AssistantMessage(tool_calls=(call,), finish_reason="tool_calls")

    worker = SupportWorker(db, {"u": vault}, Model())
    worker.workspaces = Workspaces(tmp_path / "workspaces")
    directory = worker.workspaces.for_role("u", "support").path
    (directory / "task.txt").write_text("start")
    worker.tool_factory = lambda user, room: (
        Tool("Mcp", "test", McpRequest, execute),
        *create_builtin_tools(directory),
    )
    with pytest.raises(ConnectionError, match="after tool"):
        asyncio.run(worker.work("u", owner_id="owner"))
    assert db.support.fetch("SELECT state FROM support_candidates WHERE id=?", key)[0] == expected
    if call.name in {"write", "edit"}:
        assert (directory / "task.txt").read_text() == "done"


def test_support_accounts_can_run_concurrently(support, tmp_path):
    db, vault, _ = support
    vaults = {"u": vault}
    for user in ("v", "w"):
        vaults[user] = MemoryVault(tmp_path / user)
        vaults[user].initialize()
        db.register_conversation(f"room-{user}", user)
    db.support.configure(SupportAgentSettings(), set(vaults))
    for user in vaults:
        room = db.user_conversation_ids(user)[0]
        db.support.enqueue(user, room, "timer", "检查", db.support.now(), db.support.now() + 600)

    async def run():
        barrier = asyncio.Barrier(len(vaults))

        class Model:
            async def stream(self, context):
                await barrier.wait()
                yield AssistantMessage("完成")

        worker = SupportWorker(db, vaults, Model())
        async with asyncio.timeout(5):
            await asyncio.gather(*(worker.work(user, owner_id="owner") for user in vaults))

    asyncio.run(run())
    assert (
        db.support.fetch("SELECT count(*) FROM support_candidates WHERE state='completed'")[0] == 3
    )


def test_unlimited_runner_yields_to_cancellation_between_immediate_turns():
    class Model:
        calls = 0

        async def stream(self, context):
            self.calls += 1
            assert self.calls == 1
            asyncio.get_running_loop().call_soon(runner.cancel)
            yield AssistantMessage(
                tool_calls=(ToolCall("test", "unknown", {}),), finish_reason="tool_calls"
            )

    runner = AgentRunner(Model(), max_turns=None)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(runner.run("test"))
    assert not runner.state.is_running
    assert not runner.state.pending_tool_calls


def test_explicit_turn_limit_is_still_respected_by_other_runners():
    class Model:
        async def stream(self, context):
            yield AssistantMessage(
                tool_calls=(ToolCall("test", "unknown", {}),), finish_reason="tool_calls"
            )

    with pytest.raises(MaxTurnsExceeded):
        asyncio.run(AgentRunner(Model(), max_turns=1).run("test"))


class NoBalance(Exception):
    status_code = 402


def _receipt(db, number):
    with db.agent_runs.track("u", "support", "timer", owner_id="owner") as origin:
        run_id = origin.tool_run_id
    db.agent_runs.deliver_tool_receipt(
        "u",
        run_id,
        str(number),
        EventInput(
            device_id="pc",
            producer_event_id=str(number),
            layer="notification",
            type="terminal_tool.result",
            conversation_id="room",
            payload={"text": f"receipt-{number}"},
        ),
    )


def test_receipt_is_consumed_before_side_effects_even_if_next_request_fails(support):
    db, vault, advance = support
    _receipt(db, 1)

    class Model:
        async def stream(self, context):
            if isinstance(context.messages[-1], ToolResultMessage):
                assert not context.messages[-1].is_error
                raise ConnectionError("after write")
            assert "receipt-1" in context.messages[0].text
            await worker.scan("u", owner_id="owner")
            assert worker.health()["pending_candidates"] == 0
            yield AssistantMessage(
                tool_calls=(
                    ToolCall(
                        "save", "memory_write", {"path": "support/plan.md", "content": "done"}
                    ),
                ),
                finish_reason="tool_calls",
            )

    async def run():
        await worker.scan("u", owner_id="owner")
        with pytest.raises(ConnectionError, match="after write"):
            await worker.work("u", owner_id="owner")
        for _ in range(3):
            advance(60)
            await worker.scan("u", owner_id="owner")
            await worker.work("u", owner_id="owner")
        assert db.support.count("u", "requests") == 2
        assert worker.health()["pending_candidates"] == 0
        assert (
            db.support.fetch(
                "SELECT count(*) FROM agent_tool_receipts WHERE first_reader=delivered_to"
            )[0]
            == 1
        )
        assert vault.read_text("support/plan.md") == "done"

    worker = SupportWorker(db, {"u": vault}, Model())
    asyncio.run(run())


def test_receipt_before_first_response_survives_pause_and_restart(support, tmp_path, monkeypatch):
    db, vault, advance = support
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "private"))
    cfg = AppConfig.model_validate(
        {
            "events": {"database_path": "db", "memory": {"user_dirs": {"u": "user"}}},
            "interfaces": {"http": {"enabled": True, "admin": {"enabled": True}}},
            "model": {"api_key": "fake-default"},
        }
    )
    keys = APIKeyRegistry(cfg, base_dir=tmp_path)
    _receipt(db, 1)
    seen = []

    class Model:
        async def stream(self, context):
            seen.append(context.messages[0].text)
            if len(seen) == 1:
                raise NoBalance()
            if len(seen) == 2:
                _receipt(db, 2)
            yield AssistantMessage("ok")

    def make_worker(registry):
        return SupportWorker(
            db, {"u": vault}, BalanceAwareModel(lambda key: Model(), registry, "support")
        )

    async def run():
        worker = make_worker(keys)
        await worker.scan("u", owner_id="owner")
        with pytest.raises(BalancePausedError):
            await worker.work("u", owner_id="owner")
        assert keys.balance_paused("memory") and keys.balance_paused("main")
        assert worker.health()["blocked_reason"] == "insufficient_balance"
        assert db.support.fetch("SELECT delivered_to FROM agent_tool_receipts")[0] is None
        restarted = APIKeyRegistry(cfg, base_dir=tmp_path)
        worker = make_worker(restarted)
        assert restarted.balance_paused("perception")
        for _ in range(3):
            advance(900)
            await worker.scan("u", owner_id="owner")
            await worker.work("u", owner_id="owner")
        assert len(seen) == 1 and worker.health()["pending_candidates"] == 1
        assert db.support.count("u", "runs") == 1
        restarted.update("slot:memory", "a-different-key")
        assert not restarted.balance_paused("memory") and restarted.balance_paused("support")
        restarted.resume_balance("slot:main")
        assert not APIKeyRegistry(cfg, base_dir=tmp_path).balance_paused("support")
        for _ in range(3):
            await worker.scan("u", owner_id="owner")
            await worker.work("u", owner_id="owner")
        assert len(seen) == 3 and "receipt-1" in seen[1] and "receipt-2" not in seen[1]
        assert "receipt-1" not in seen[2] and "receipt-2" in seen[2]
        assert worker.health()["pending_candidates"] == 0

    asyncio.run(run())


def test_duplicate_old_wakes_cannot_replay_consumed_receipts(support):
    db, vault, _ = support
    _receipt(db, 1)
    now = db.support.now()
    for _ in range(3):
        key = db.support.enqueue("u", "room", "receipt", "waiting", now, now + 900)
        db.support.db.execute("UPDATE support_candidates SET attempts=1 WHERE id=?", (key,))

    class Model:
        async def stream(self, context):
            yield AssistantMessage("finished")

    async def run():
        worker = SupportWorker(db, {"u": vault}, Model())
        await worker.scan("u", owner_id="owner")
        assert worker.health()["pending_candidates"] == 1
        await worker.work("u", owner_id="owner")
        db.support.enqueue("u", "room", "receipt", "already delivered", now, now + 900)
        await worker.work("u", owner_id="owner")
        assert db.support.count("u", "requests") == 1
        assert worker.health()["pending_candidates"] == 0

    asyncio.run(run())


def test_upgrade_retires_only_activity_wakes_and_preserves_other_work(tmp_path):
    import json

    path = tmp_path / "events.db"
    now = datetime(2026, 12, 21, 23, 59, tzinfo=UTC)
    with SQLiteStore(path, clock=lambda: now) as db:
        db.register_conversation("room", "u")
        db.sessions.acquire_scheduler("owner")
        _receipt(db, 1)
        legacy = json.dumps(
            ["proactive", db.timezone, ["conversation.settled", "desktop.window_span"], True]
        )
        with db._transaction():
            conn = db.support.db
            conn.execute("PRAGMA user_version=70")
            conn.execute("DROP TABLE support_state")
            conn.execute(
                "CREATE TABLE support_state(user_id TEXT PRIMARY KEY,config TEXT, "
                "coverage REAL, policy_epoch INTEGER, last_match REAL, last_run REAL, "
                "blocked TEXT,paused INTEGER)"
            )
            conn.execute("INSERT INTO support_state VALUES('u',?,0,5,NULL,NULL,NULL,0)", (legacy,))
            conn.execute("CREATE TABLE support_signals(seq INTEGER PRIMARY KEY)")
            for i, (kind, state) in enumerate(
                [
                    ("discovery", "pending"),
                    ("discovery", "running"),
                    ("discovery", "completed"),
                    ("schedule", "pending"),
                    ("receipt", "pending"),
                ]
            ):
                conn.execute(
                    "INSERT INTO support_candidates"
                    "(id,user_id,room,kind,ready,expires,state,reason) "
                    "VALUES(?,'u','room',?,?,?,?,?)",
                    (str(i), kind, now.timestamp(), now.timestamp() + 3600, state, "old"),
                )
    with SQLiteStore(path, clock=lambda: now) as db:
        db.support.configure(SupportAgentSettings(allow_perception=True), {"u"})
        assert db.support.state("u")["policy_epoch"] == 5
        assert db.support.state("u")["next_wake"] == now.timestamp() + 60
        assert not db.support.one("SELECT 1 FROM sqlite_schema WHERE name='support_signals'")
        assert [
            r[0] for r in db.support.rows("SELECT state FROM support_candidates ORDER BY id")
        ] == ["cancelled", "cancelled", "completed", "pending", "pending"]
        assert db.support.receipt_rooms("u") == {"room"}
        assert db.support.fetch("PRAGMA integrity_check")[0] == "ok"
        assert not db.support.one("PRAGMA foreign_key_check")


def test_dispatch_shows_configured_wakes_and_next_local_time(support):
    from types import SimpleNamespace

    pytest.importorskip("aiohttp")
    pytest.importorskip("segno")
    from aiohttp.test_utils import make_mocked_request
    from aiohttp.web import Application

    from purin.config.models import HTTPAdminSettings
    from purin.interfaces.admin.routes import AdminPanel
    from purin.interfaces.http_routes.common import HTTP_INTERFACE

    db, _, _ = support
    db.support.configure(SupportAgentSettings(wake_times=["07:15", "20:45"]), {"u"})
    app = Application()
    auth = SimpleNamespace(session=lambda req: SimpleNamespace(csrf="demo"))
    panel = AdminPanel(HTTPAdminSettings(), {}, bucket_threshold=100, auth=auth)
    app[HTTP_INTERFACE] = SimpleNamespace(
        gateway=SimpleNamespace(store=db), devices=SimpleNamespace(display_names=lambda _: {})
    )

    async def render():
        page = await panel.dispatch(make_mocked_request("GET", "/admin/dispatch", app=app))
        assert page.status == 200 and "07:15、20:45" in page.text
        assert "2026-12-23 20:45" in page.text
        graph = await panel.agents(make_mocked_request("GET", "/admin/agents", app=app))
        assert 'data-wake-times="07:15、20:45"' in graph.text

    asyncio.run(render())
