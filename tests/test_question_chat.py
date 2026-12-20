"""Questions stay in the card tray. Only answers and replies enter shared dialogue."""

import asyncio
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer
from pydantic import SecretStr

from purin.agent import AssistantMessage, ToolContext
from purin.agent.tools.event_query import EventQuery, create_event_query_tool
from purin.config.models import HTTPDeviceSettings, HTTPSettings
from purin.events.ingress.gateway import EventGateway
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface


def test_question_round_trip(tmp_path: Path) -> None:
    async def run() -> None:
        with SQLiteStore(tmp_path / "events.sqlite3") as store:
            settings = HTTPSettings(
                enabled=True,
                devices=[
                    HTTPDeviceSettings(
                        device_id=name,
                        user_id="u",
                        conversation_id=room,
                        device_type="mobile" if name == "phone" else "desktop",
                        token=SecretStr(name + "-token"),
                    )
                    for name, room in (("pc", "chat"), ("phone", "chat"), ("other", "private"))
                ],
            )
            gateway = EventGateway(store)
            interface = HTTPInterface(settings, gateway, base_dir=tmp_path)
            store.sessions.acquire_scheduler("test")
            question = store.questions.create(
                user_id="u",
                conversation_id="chat",
                run_id="run",
                call_id="ask",
                title="日期",
                question="选哪几天？",
                options=["周一", "周二", "周三"],
                multi_select=True,
                reply_device_id="pc",
            )

            def auth(device: str) -> dict[str, str]:
                return {"X-Device-ID": device, "Authorization": "Bearer " + device + "-token"}

            async with TestClient(TestServer(interface.create_app())) as client:

                async def history(device: str, suffix: str = "") -> dict:
                    resp = await client.get(
                        "/v1/history?view=dialogue" + suffix, headers=auth(device)
                    )
                    assert resp.status == 200
                    return await resp.json()

                url = f"/v1/questions/{question.id}/answer"
                body = {"selected_options": ["周一", "周三"], "answer_text": " 下午 "}

                async def pending(device: str) -> list:
                    resp = await client.get("/v1/questions?status=pending", headers=auth(device))
                    assert resp.status == 200
                    return (await resp.json())["items"]

                assert not (await history("pc"))["items"]
                assert (await pending("pc"))[0]["id"] == question.id
                assert (await pending("phone"))[0]["question"] == "选哪几天？"
                assert (await client.post(url, headers=auth("other"), json=body)).status == 404
                assert (await client.post(url, headers=auth("pc"), json={})).status == 400
                assert (await client.post(url, headers=auth("phone"), json=body)).status == 200
                assert (await client.post(url, headers=auth("phone"), json=body)).status == 200
                assert (
                    await client.post(url, headers=auth("pc"), json={"answer_text": "周末"})
                ).status == 409
                assert not (await history("other"))["items"]
                assert not store.list_events("notification", user_id="u")
                assert len(store.list_events("conversation", user_id="u")) == 1
                page = await history("pc")
                assert page == await history("phone")
                assert not await pending("phone") and not await pending("pc")
                (answer,) = page["items"]
                assert "选哪几天" not in str(page)
                assert answer["role"] == "user" and answer["text"] == "周一、周三\n下午"
                assert answer["answer_to"] == question.id
                assert answer["device_id"] == "phone" and answer["answer_status"] == "queued"
                job = store.sessions.claim_next()
                assert job and job.wake_policy == "immediate" and job.priority == 0
                assert store.sessions.claim_next() is None
                messages = store.sessions.get_run_messages(job.job_id)
                assert messages[-1].text == answer["text"]
                assert question.id in messages[-1].origin
                assert store.sessions.finish_reply_attempt(
                    job.job_id, messages=(*messages, AssistantMessage("收到")), response="收到"
                )
                final = await history("phone")
                assert final == await history("pc")
                reply, answer = final["items"]
                assert answer["answer_status"] == "completed" and reply["text"] == "收到"
                first = await history("pc", "&limit=1")
                second = await history("pc", "&limit=1&cursor=" + first["next_cursor"])
                assert second["items"] == [answer]
                result = await create_event_query_tool(store, "u").execute(
                    EventQuery(layer="conversation"), ToolContext("q", 1)
                )
                assert "周一、周三" in result.content and "选哪几天" not in result.content
                ignored = store.questions.create(
                    user_id="u",
                    conversation_id="chat",
                    run_id="test",
                    call_id="dismiss",
                    title="忽略",
                    question="要提醒吗？",
                )
                resp = await client.post(
                    f"/v1/questions/{ignored.id}/dismiss", headers=auth("pc"), json={}
                )
                assert resp.status == 200 and not await pending("phone")
                assert await history("phone") == final
                assert not any(
                    j.layer == "conversation" for j in store.sessions.list_jobs(status="queued")
                )

    asyncio.run(run())


def test_existing_dialogue_and_unanswered_question_upgrade(tmp_path: Path) -> None:
    import sqlite3

    from purin.events.core.types import Device

    path = tmp_path / "db"
    with SQLiteStore(path) as store:
        store.register_device(Device(device_id="phone", user_id="u"))
        store.register_conversation("room", "u")
        gateway = EventGateway(store)
        asyncio.run(
            gateway.conversation.connect("phone", "room").send(
                "先帮我看看", occurred_at=store.now_utc()
            )
        )
        q = store.questions.create(
            user_id="u",
            conversation_id="room",
            run_id="run",
            call_id="q",
            title="型号",
            question="哪种芯片？",
        )
    db = sqlite3.connect(path)
    db.executescript("""
        ALTER TABLE dialogue_entries RENAME TO previous;
        CREATE TABLE dialogue_entries (
          seq INTEGER PRIMARY KEY,user_id TEXT NOT NULL,conversation_id TEXT NOT NULL,
          event_id TEXT UNIQUE REFERENCES conversation_events(event_id),
          output_id TEXT UNIQUE REFERENCES outputs(output_id),completed_at TEXT,
          question_id TEXT UNIQUE REFERENCES user_questions(id)
        );
        INSERT INTO dialogue_entries SELECT *,NULL FROM previous;
        DROP TABLE previous;
        INSERT INTO dialogue_entries(user_id,conversation_id,question_id)
          SELECT user_id,conversation_id,id FROM user_questions;
        PRAGMA user_version=68;
    """)
    db.close()
    with SQLiteStore(path) as store:
        assert store._connection.execute("PRAGMA foreign_key_check").fetchall() == []
        original, _ = store.history.browse_history(
            user_id="u", conversation_id="room", view="dialogue"
        )
        assert [i.text for i in original] == ["先帮我看看"]
        assert (
            store.questions.get(user_id="u", conversation_id="room", id=q.id).question
            == "哪种芯片？"
        )
        store.questions.answer(
            user_id="u", conversation_id="room", device_id="phone", id=q.id, answer_text="ESP32"
        )
    with SQLiteStore(path) as store:
        page, _ = store.history.browse_history(user_id="u", conversation_id="room", view="dialogue")
        assert [i.text for i in page] == ["ESP32", "先帮我看看"]
        assert page[0].answer_to == q.id
