"""Main-session summaries are audit nodes, never additional conversation messages."""

import asyncio
import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from purin.agent import AgentContext, AgentRunner, AssistantMessage, ModelEvent
from purin.agent.context import ContextBudget, MainContextManager, ModelSummarizer
from purin.agent.core.activity import AgentActivity
from purin.events.core import Device, EventInput
from purin.events.ingress import EventGateway
from purin.events.runtime import RunScheduler
from purin.events.storage.schema import SCHEMA_VERSION
from purin.events.storage.sqlite import SQLiteStore

SCOPE = dict(user_id="owner", conversation_id="room")


@pytest.mark.parametrize("success", [True, False])
def test_summary_live_retry_restart_and_isolation(tmp_path: Path, success: bool) -> None:
    path = tmp_path / "data.sqlite"
    entered, resume = asyncio.Event(), asyncio.Event()
    monitor = AgentActivity()
    too_long = "超" * 80
    expected = "之前的目标和待办" if success else too_long

    class Model:
        attempts = 0

        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            if "摘要预算" in context.system_prompt or "上次超长" in context.system_prompt:
                self.attempts += 1
                entered.set()
                await resume.wait()
                yield AssistantMessage(too_long if self.attempts == 1 else expected)
            else:
                yield AssistantMessage("收到")

    model = Model()

    def runner(_: str) -> AgentRunner:
        manager = MainContextManager(
            ContextBudget(2200, reserve_tokens=100, keep_recent_tokens=400, max_summary_tokens=160),
            ModelSummarizer(model, input_limit=6000),
        )
        return AgentRunner(model, context_manager=manager, activity=monitor.observe("main"))

    async def run() -> str:
        with SQLiteStore(path) as store:
            store.register_conversation("room", "owner")
            store.register_device(Device(device_id="phone", user_id="owner"))
            gateway = EventGateway(store)
            async with RunScheduler(gateway, runner) as scheduler:
                endpoint = gateway.conversation.connect("phone", "room")
                first = await endpoint.send("旧" * 380, occurred_at=store.now_utc())
                assert first.job_id
                assert (await scheduler.wait(first.job_id)).status == "completed"
                second = await endpoint.send("新" * 360, occurred_at=store.now_utc())
                assert second.job_id
                await asyncio.wait_for(entered.wait(), 3)
                try:
                    page, _ = store.history.browse_history(**SCOPE, view="chat")
                    assert page[0].role == "summary" and not page[0].text
                    assert page[0].transcript["summary"]["status"] == "running"
                    assert monitor.snapshot("main")["events"][0]["type"] == "summary_start"
                    assert not store.history.current_summary("owner", "room")
                    marker = page[0].id
                finally:
                    resume.set()
                job = await asyncio.wait_for(scheduler.wait(second.job_id), 3)
                assert job.status == ("completed" if success else "failed"), job.error
                assert model.attempts == 2
                assert any(e["type"] == "summary_end" for e in monitor.snapshot("main")["events"])
                assert expected not in str(monitor.snapshot("main"))
                return marker

    marker = asyncio.run(run())
    with SQLiteStore(path) as store:
        actual, _ = store.history.browse_history(**SCOPE, view="chat")
        sliced = []
        cursor = None
        while True:
            page, cursor = store.history.browse_history(
                **SCOPE, view="chat", cursor=cursor, limit=1
            )
            sliced.extend(page)
            if not cursor:
                break
        assert sliced == actual
        (node,) = (r for r in actual if r.role == "summary")
        assert node.id == marker and node.occurred_at and node.text == expected
        assert actual[actual.index(node) + 1].role == "user"
        info = node.transcript["summary"]
        assert info["added"] == info["covered"] == 2
        assert info["limit"] == 160 and info["used"] == len(expected.encode())
        assert info["retries"] == [240]
        assert info["status"] == ("completed" if success else "failed")
        assert node.transcript["is_error"] != success
        current = store.history.current_summary("owner", "room")
        if success:
            assert current == {"covered": 2, "compactions": 1, "text": expected}
        else:
            assert current is None and "未采用" in info["error"]
        messages, _ = store.history.browse_history(**SCOPE, view="dialogue")
        assert not any(r.role == "summary" or expected in r.text for r in messages)
        assert expected not in str(store.sessions.history("room", "owner"))
        store.register_conversation("second", "owner")
        assert not store.history.current_summary("owner", "second")
        assert not store.history.browse_history(
            user_id="owner", conversation_id="second", view="chat"
        )[0]


def test_v69_failure_has_no_invented_summary(tmp_path: Path) -> None:
    path = tmp_path / "events.sqlite"
    with SQLiteStore(path) as store:
        store.register_conversation("room", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        store.append(
            EventInput(
                producer_event_id="test",
                device_id="phone",
                layer="conversation",
                conversation_id="room",
                type="user.message",
                occurred_at=store.now_utc(),
                payload={"text": "existing input"},
            )
        )
        store.sessions.acquire_scheduler("test")
        job = store.sessions.claim_next()
        assert job
        store.sessions.fail_job(job.job_id, "SummaryError: Summary output exceeds max_tokens")
    db = sqlite3.connect(path)
    with db:
        db.execute("ALTER TABLE session_history DROP COLUMN summaries")
        db.execute("PRAGMA user_version=69")
    db.close()
    with SQLiteStore(path) as store:
        assert store._connection.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        items, _ = store.history.browse_history(**SCOPE, view="chat")
        assert items[0].role == "summary" and items[0].text == ""
        assert "旧版未保存" in items[0].transcript["summary"]["error"]
        assert items[1].text == "existing input"
