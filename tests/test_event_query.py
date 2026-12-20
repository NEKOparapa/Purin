"""History lookups must stay inside the current account, permission epoch and time window."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from purin.agent import AssistantMessage, ToolCall, ToolContext, ToolResultMessage
from purin.agent.tools.event_query import EventQuery, create_event_query_tool
from purin.agent.tools.support import SupportSession
from purin.config.models import SupportAgentSettings
from purin.events.core.types import Device
from purin.events.ingress.gateway import EventGateway
from purin.events.runtime.support_worker import SupportWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault

NOW = datetime(2026, 12, 18, 1, tzinfo=UTC)


def _stage(store: SQLiteStore, room: str = "chat") -> SupportSession:
    r = store.support
    return SupportSession(r, "u", room, r.state("u")["policy_epoch"])


def test_history_finds_older_context_across_rooms_without_leaking_accounts_or_secrets(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
            store.register_device(Device(device_id="pc", user_id="u"))
            store.register_device(Device(device_id="phone", user_id="v"))
            store.register_conversation("chat", "u")
            store.register_conversation("other", "u")
            store.register_conversation("foreign", "v")
            r = store.support
            r.configure(SupportAgentSettings(allow_perception=False), {"u", "v"})
            gateway = EventGateway(store)
            chat = gateway.conversation.connect("pc", "chat")
            other = gateway.conversation.connect("pc", "other")
            foreign = gateway.conversation.connect("phone", "foreign")
            await chat.send("ESP32 一周前", occurred_at=NOW - timedelta(days=7, seconds=1))
            start = NOW - timedelta(days=6)
            await chat.send("甲" * 900 + "ESP32 超时" + "乙" * 900, occurred_at=start)
            await other.send("ESP32 另一个房间", occurred_at=start)
            await foreign.send("ESP32 别的账号", occurred_at=start)
            await chat.send(
                "换线无效\napi_key=hidden-value", occurred_at=start + timedelta(minutes=1)
            )
            await chat.send("修好了", occurred_at=start + timedelta(minutes=2))
            await chat.send("ESP32 记录二", occurred_at=NOW - timedelta(hours=1))
            for i in range(20):
                await chat.send(f"后来的闲聊{i}", occurred_at=NOW)
            stage = _stage(store)
            tool = create_event_query_tool(store, "u", support=stage)
            ctx = ToolContext("history", 1)
            latest = await tool.execute(EventQuery(limit=2), ctx)
            assert [item["text"] for item in json.loads(latest.content)["conversation"]] == [
                "后来的闲聊19",
                "后来的闲聊18",
            ]
            args = EventQuery(query=" esp32 ")
            result = await tool.execute(args, ctx)
            assert not result.is_error
            data = json.loads(result.content)
            assert data["perception"] == [] and not data["perception_enabled"]
            fourth, other_hit, first, old = data["conversation"]
            assert old["text"] == "ESP32 一周前"
            assert other_hit["text"] == "ESP32 另一个房间" and "following" not in other_hit
            assert "别的账号" not in result.content
            second, third = first["following"]
            assert first["ref"].startswith("event:") and first["role"] == "user"
            assert len(first["text"]) <= 320 and "ESP32 超时" in first["text"]
            assert "换线无效" in second["text"] and "hidden-value" not in result.content
            assert third["text"] == "修好了" and fourth["text"] == "ESP32 记录二"
            assert "闲聊" not in result.content
            recent = await tool.execute(
                EventQuery(query="Esp32", layer="conversation", limit=1), ctx
            )
            assert json.loads(recent.content)["conversation"] == [fourth]
            none = await tool.execute(EventQuery(query="hidden-value"), ctx)
            assert not json.loads(none.content)["conversation"]
            activity = await tool.execute(EventQuery(query="ESP32", layer="perception"), ctx)
            assert not json.loads(activity.content)["perception"]
            scoped = create_event_query_tool(store, "v", support=stage)
            assert (await scoped.execute(args, ctx)).is_error
            tiny = ToolContext("history", 2, result_fits=lambda s: len(s) <= 2)
            assert (await tool.execute(args, tiny)).is_error
            for invalid in ("api_key=private", "a\nb"):
                assert (await tool.execute(EventQuery(query=invalid), ctx)).is_error
            r.db.execute("UPDATE support_state SET paused=1 WHERE user_id='u'")
            assert (await tool.execute(args, ctx)).is_error
            r.db.execute(
                "UPDATE support_state SET paused=0,policy_epoch=policy_epoch+1 WHERE user_id='u'"
            )
            assert (await tool.execute(args, ctx)).is_error

    asyncio.run(scenario())


def test_history_allows_repeated_queries_but_bounds_results_and_redacts_audit(
    tmp_path: Path,
) -> None:
    for query in (" ", "x" * 121):
        with pytest.raises(ValueError):
            EventQuery(query=query)
    for limit in (0, 21):
        with pytest.raises(ValueError):
            EventQuery(query="test", limit=limit)
    with pytest.raises(ValueError):
        EventQuery.model_validate({"query": "test", "room": "other"})

    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(SupportAgentSettings(), {"u"})
        vault = MemoryVault(tmp_path / "memory", timezone="Asia/Shanghai")
        vault.initialize()
        worker = SupportWorker(store, {"u": vault}, None)
        stage = _stage(store)
        tools = {t.name: t for t in worker.tools(stage)}
        tool = tools["event_query"]

        async def check_queries() -> None:
            for query in ("esp32", "ESP32", "烧录", "超时"):
                result = await tool.execute(EventQuery(query=query), ToolContext("h", 1))
                assert not result.is_error
                assert not json.loads(result.content)["conversation"]

        asyncio.run(check_queries())
        with store.agent_runs.track("u", "support", "discovery") as run:
            call = ToolCall("h", "event_query", {"query": "private term", "extra": "private"})
            run.append(AssistantMessage(tool_calls=(call,), finish_reason="tool_calls"))
            run.append(ToolResultMessage("h", call.name, "invalid input: private term", True))
        records = r.rows("SELECT message FROM agent_run_messages")
        assert len(records) == 2 and all("private" not in row["message"] for row in records)


def test_all_layers_cross_conversations_without_crossing_accounts(tmp_path: Path) -> None:
    from purin.config.models import MemorySettings
    from purin.events.runtime.memory_worker import MemoryWorker
    from purin.events.storage.repositories.records import RecordBatchInput, RecordInput

    async def run() -> None:
        now = NOW
        with SQLiteStore(
            tmp_path / "db", clock=lambda: now, records_storage_path=tmp_path / "records"
        ) as store:
            for device, user, room in (
                ("pc", "u", "desk"),
                ("phone", "u", "mobile"),
                ("tablet", "v", "else"),
            ):
                store.register_device(Device(device_id=device, user_id=user))
                store.register_conversation(room, user)
            gateway = EventGateway(store)
            r = store.support
            r.configure(SupportAgentSettings(allow_perception=True), {"u"})
            stage = _stage(store, "desk")
            await gateway.conversation.connect("phone", "mobile").send(
                "ESP32 烧录", occurred_at=now
            )
            store.sessions.acquire_scheduler("local-test")
            job = store.sessions.claim_next()
            assert job
            assert store.sessions.finish_reply_attempt(
                job.job_id,
                messages=(
                    *store.sessions.get_run_messages(job.job_id),
                    AssistantMessage("ESP32 已解决"),
                ),
                response="ESP32 已解决",
            )
            for device, room, topic in (
                ("phone", "mobile", "ESP32"),
                ("tablet", "else", "ESP32_foreign"),
            ):
                await gateway.notification.connect(device, room).publish(
                    "demo.notice",
                    {"message": topic + " 到点", "password": "dummy-value"},
                    occurred_at=now,
                )
                await gateway.perception.connect(device, conversation_id=room).observe(
                    "mobile.app_usage",
                    {"foreground_app": topic},
                    occurred_at=now,
                )
                await gateway.submit_records(
                    device,
                    RecordBatchInput(
                        record_type="document",
                        items=[
                            RecordInput(
                                occurred_at=now, title="笔记", content="x" * 8500 + topic + " 文档"
                            ),
                            RecordInput(
                                occurred_at=now,
                                title="小结",
                                content={"name": topic, "token": "dummy-value"},
                            ),
                        ],
                    ),
                )
            await gateway.perception.connect("pc").observe(
                "mobile.app_usage", {"foreground_app": "ESP32Desk"}, occurred_at=now
            )
            store.notifications.send_user_notification(
                user_id="u",
                conversation_id="desk",
                targets=("pc",),
                title="ESP32 提醒",
                body="通知正文",
                expires_at=None,
                files=[],
                request_key="key",
                fingerprint="test",
            )
            # Look past the old seven-day window and the discovery index's retention period.
            now += timedelta(days=40)
            r.db.execute("DELETE FROM support_signals")
            calls = []
            main = create_event_query_tool(store, "u")
            perception = create_event_query_tool(
                store, "u", on_result=lambda key, rows: calls.append((key, rows))
            )
            support = create_event_query_tool(store, "u", support=stage)
            ctx = ToolContext("lookup", 1)
            vault = MemoryVault(tmp_path / "vault", timezone="Asia/Shanghai")
            vault.initialize()
            memory = MemoryWorker(
                store, {"u": vault}, None, MemorySettings(), timezone="Asia/Shanghai"
            )._agents["u"].event_query
            for tool in (main, perception, support, memory):
                result = await tool.execute(EventQuery(query="esp32"), ctx)
                assert not result.is_error, result.content
                data = json.loads(result.content)
                assert "dummy-value" not in result.content and "foreign" not in result.content
                assert {i["role"] for i in data["conversation"]} == {"user", "assistant"}
                assert {i["type"] for i in data["notification"]} == {
                    "device.notification",
                    "demo.notice",
                }
                assert len(data["perception"]) == 2 and len(data["record"]) == 2
                for layer in ("conversation", "perception", "notification", "record"):
                    one = await tool.execute(EventQuery(layer=layer, query="esp32", limit=1), ctx)
                    second = await tool.execute(
                        EventQuery(
                            layer=layer,
                            query="esp32",
                            limit=1,
                            cursor=json.loads(one.content)["next_cursor"],
                        ),
                        ctx,
                    )
                    assert (
                        json.loads(one.content)[layer] + json.loads(second.content)[layer]
                        == data[layer]
                    )
                excluded = await tool.execute(EventQuery(query="esp32", end=NOW.isoformat()), ctx)
                assert all(not v for v in json.loads(excluded.content).values())
                selected = await tool.execute(
                    EventQuery(query="esp32", start="2026-12-18", end="2026-12-19"), ctx
                )
                assert json.loads(selected.content) == data
                ref = next(i["ref"] for i in data["record"] if "文档" in i["text"])
                cursor = 0
                text = ""
                while True:
                    part = json.loads(
                        (await tool.execute(EventQuery(ref=ref, cursor=cursor), ctx)).content
                    )
                    text += part["record"][0]["text"]
                    if "next_cursor" not in part:
                        break
                    cursor = part["next_cursor"]
                assert text == "笔记\n" + "x" * 8500 + "ESP32 文档"
                foreign = await create_event_query_tool(store, "v").execute(
                    EventQuery(ref=ref), ctx
                )
                assert not json.loads(foreign.content)["record"]
            assert calls and len(calls[0][1]) == 2
            assert not store._connection.in_transaction
            assert not store.support.one("SELECT 1 FROM agent_runs")
            for fields in ({"user_id": "v"}, {"conversation_id": "else"}, {"layer": "unknown"}):
                with pytest.raises(ValueError):
                    EventQuery.model_validate(fields)

    asyncio.run(run())


def test_support_history_permissions_also_apply_to_direct_refs(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        store.register_device(Device(device_id="pc", user_id="u"))
        store.register_conversation("chat", "u")
        r = store.support
        r.configure(SupportAgentSettings(allow_perception=True), {"u"})
        pc = EventGateway(store).perception.connect("pc", conversation_id="chat")
        receipt = asyncio.run(
            pc.observe(
                "mobile.location",
                {
                    "latitude": 31.123456,
                    "longitude": 120.123456,
                    "coordinate_system": "wgs84",
                    "accuracy_m": 5,
                    "kind": "arrival",
                },
                occurred_at=NOW,
            )
        )
        store.finish_mobile_location(receipt.event.event_id, "private address")
        ctx = ToolContext("h", 1)
        args = EventQuery(layer="perception")
        main = asyncio.run(create_event_query_tool(store, "u").execute(args, ctx))
        ref = json.loads(main.content)["perception"][0]["ref"]
        support = create_event_query_tool(store, "u", support=_stage(store))
        for query in (args, EventQuery(ref=ref)):
            result = asyncio.run(support.execute(query, ctx))
            assert not json.loads(result.content)["perception"]
        r.configure(SupportAgentSettings(allow_perception=True, allow_location=True), {"u"})
        assert asyncio.run(support.execute(args, ctx)).is_error
        current = create_event_query_tool(store, "u", support=_stage(store))
        visible = asyncio.run(current.execute(EventQuery(ref=ref), ctx))
        assert json.loads(visible.content)["perception"][0]["text"] == "到达"
        assert "private address" not in visible.content and "31.123456" not in visible.content
