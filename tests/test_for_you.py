import asyncio
import sqlite3
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer
from pydantic import SecretStr

from purin.config.models import (
    HTTPDeviceSettings,
    HTTPDeviceType,
    HTTPSettings,
    SupportAgentSettings,
)
from purin.events.ingress.gateway import EventGateway
from purin.events.storage.notifications import FileSnapshot
from purin.events.storage.schema import SCHEMA_VERSION
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface


def test_for_you_and_reminders(tmp_path: Path) -> None:
    async def scenario() -> None:
        now = datetime(2026, 12, 16, 10, tzinfo=UTC)
        with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
            store.register_conversation("chat", "u")
            store.register_conversation("other", "u")
            bindings: list[tuple[str, str, HTTPDeviceType]] = [
                ("phone", "chat", "mobile"),
                ("camera", "chat", "maixcam"),
                ("board", "chat", "esp32"),
                ("desktop", "chat", "desktop"),
                ("elsewhere", "other", "desktop"),
            ]
            settings = HTTPSettings(
                enabled=True,
                devices=[
                    HTTPDeviceSettings(
                        device_id=device,
                        device_type=kind,
                        user_id="u",
                        conversation_id=room,
                        token=SecretStr(device + "-token"),
                    )
                    for device, room, kind in bindings
                ],
            )
            interface = HTTPInterface(settings, EventGateway(store), base_dir=tmp_path)
            r = store.support
            r.configure(SupportAgentSettings(enabled=True, mode="prepare_only"), {"u"})
            end = now.timestamp() + 3600
            r.db.execute(
                """INSERT INTO support_focus VALUES(
                    'f','u','chat',1,'Learn','study','book','private','[]','Practice',
                    'Finish','active',NULL,NULL,?,?)""",
                (end, r.now()),
            )
            r.db.execute(
                "INSERT INTO support_artifacts VALUES"
                "('a','u','chat','f','quiz.md','text/markdown',?,?,?)",
                (sha256(b"abc").hexdigest(), b"abc", end),
            )
            r.action("u", "chat", "f", "batch", "prepare", "Quiz", key="a")

            def auth(device: str) -> dict[str, str]:
                return {"X-Device-ID": device, "Authorization": "Bearer " + device + "-token"}

            async with TestClient(TestServer(interface.create_app())) as client:
                phone, desktop, other = map(auth, ("phone", "desktop", "elsewhere"))
                board = auth("board")
                assert interface.devices.notification_targets("u", "chat") == {"phone", "desktop"}
                claim = await client.post(
                    "/v1/terminal-tools/claim", headers=board, json={"tools": ["esp_card"]}
                )
                assert claim.status == 200
                assert "esp_card" in interface.device_capabilities.tools("board")
                url = "/v1/for-you"
                assert (await client.get(url)).status == 401
                assert (await client.get(url, headers=auth("camera"))).status == 403
                assert not (await (await client.get(url, headers=other)).json())["materials"]
                empty = await (await client.get(url, headers=phone)).json()
                assert empty == {"materials": [], "focuses": [], "enabled": True}
                assert (await client.post(url + "/materials/a/read", headers=phone)).status == 404
                assert (await client.post(url + "/focuses/f/1/pause", headers=phone)).status == 404

                with store._transaction():
                    mid = store.for_you.deliver_material(
                        "u",
                        "chat",
                        name="review.md",
                        summary="Review",
                        content="abc",
                        expires_at=end,
                    )
                    store.for_you.publish_followup(
                        "u", "chat", "f", title="Reading", next_step="Chapter 1", expires_at=end
                    )
                details = f"{url}/materials/{mid}/"
                assert (await client.post(details + "read", headers=other)).status == 404
                first = await (await client.get(url, headers=phone)).json()
                assert first["materials"][0]["read"] is False
                assert first["materials"][0]["name"] == "review.md"
                (entry,) = first["focuses"]
                assert entry["id"] != "f"
                assert entry == {
                    "id": entry["id"],
                    "goal": "Reading",
                    "next_step": "Chapter 1",
                    "version": 1,
                    "status": "active",
                }
                for bad in ("limit=0", "offset=-1", "view=notifications", "limit=4&limit=5"):
                    assert (await client.get(url + "?" + bad, headers=board)).status == 400
                first_page = await (
                    await client.get(url + "?view=all&limit=1", headers=board)
                ).json()
                assert first_page["materials"] == first["materials"]
                assert first_page["total"] == 2 and not first_page["focuses"]
                second = await (await client.get(url + "?limit=1&offset=1", headers=board)).json()
                assert not second["materials"] and second["focuses"] == first["focuses"]
                assert (await (await client.get(url + "?view=focuses", headers=other)).json())[
                    "total"
                ] == 0
                assert (await (await client.post(details + "read", headers=board)).json()) == {
                    "content": "abc"
                }
                assert (await (await client.get(url, headers=phone)).json())["materials"][0]["read"]
                assert (await (await client.post(details + "read", headers=desktop)).json())[
                    "content"
                ] == "abc"
                assert (await client.post(details + "archive", headers=board)).status == 200
                row = (await (await client.get(url, headers=phone)).json())["materials"][0]
                assert row["archived"] and row["read"]
                files = await (await client.get(url + "?view=materials", headers=board)).json()
                assert files["total"] == 0 and not files["focuses"]
                archive = await (
                    await client.get(url + "?view=archived&offset=4", headers=board)
                ).json()
                assert archive["materials"] == [row] and archive["offset"] == 0
                assert (await client.post(details + "restore", headers=phone)).status == 200
                focus = f"{url}/focuses/{entry['id']}/"
                assert (await client.post(focus + "1/pause", headers=other)).status == 404
                assert (await client.post(focus + "1/pause", headers=board)).status == 200
                assert not r.available(r.focus("u", "chat", "f"))
                assert (await client.post(focus + "1/resume", headers=desktop)).status == 409
                assert (await client.post(focus + "2/resume", headers=desktop)).status == 200
                r.configure(SupportAgentSettings(enabled=False), set())
                disabled = await (await client.get(url, headers=phone)).json()
                assert not disabled["enabled"] and disabled["materials"][0]["id"] == mid
                assert (await client.post(details + "read", headers=phone)).status == 200
                assert (await client.post(focus + "3/pause", headers=phone)).status == 404
                assert not r.rows("SELECT * FROM user_notifications")
                nid = store.notifications.send_user_notification(
                    user_id="u",
                    conversation_id="chat",
                    targets=("phone", "desktop"),
                    title="Reminder",
                    body="Read",
                    expires_at=now + timedelta(minutes=20),
                    files=[FileSnapshot("note.txt", "text/plain", b"text")],
                    request_key="one",
                    fingerprint="one",
                )
                card = "/v1/notifications/" + nid + "/"
                for action in ("received", "read", "confirm", "snooze10", "snooze30", "undo"):
                    assert (await client.post(card + action, headers=board)).status == 403
                assert (await client.get(card + "files/note", headers=board)).status == 403
                assert (await client.get("/v1/notifications", headers=board)).status == 403
                dates = (
                    "/v1/schedule?start=2026-12-16T00:00:00Z&end=2026-12-17T00:00:00Z"
                    "&include_notifications=1"
                )
                assert (await client.get(dates, headers=board)).status == 403
                assert (await client.get(dates + "&view=summary", headers=phone)).status == 400
                assert (await client.get(dates, headers=phone)).status == 200
                assert (await client.post(card + "confirm", headers=other)).status == 404
                assert (await client.post(card + "snooze30", headers=phone)).status == 409
                assert (await client.post(card + "confirm", headers=desktop)).status == 200
                assert (await client.post(card + "snooze10", headers=phone)).status == 200
                assert (await client.post(card + "undo", headers=phone)).status == 200
                assert not r.rows("SELECT * FROM schedules")
                for _ in range(2):
                    result = await client.post(card + "snooze10", headers=phone)
                    assert (await result.json())["snoozed_until"]
                assert len(r.rows("SELECT * FROM schedules")) == 1
                now += timedelta(minutes=11)
                store.schedules.dispatch_due_schedules(
                    notification_targets=lambda *_: ("phone", "desktop")
                )
                path = "/v1/notifications"
                page = await (await client.get(path, headers=phone)).json()
                assert (
                    len(page["items"]) == 2
                    and page["items"][1]["reminded"]
                    and page["items"][0]["attachments"][0]["name"] == "note.txt"
                )
                page = await (await client.get(path, headers=desktop)).json()
                assert len(page["items"]) == 1 and page["items"][0]["confirmed"]
                # A reminder authored before the upgrade must skip the board at dispatch.
                store.schedules.schedule_notification(
                    user_id="u",
                    conversation_id="chat",
                    targets=("board", "phone"),
                    title="Legacy",
                    body="Read",
                    notify_at=now + timedelta(seconds=5),
                    expires_at=None,
                    files=[],
                    request_key="old",
                    fingerprint="old",
                )
                now += timedelta(seconds=6)
                store.schedules.dispatch_due_schedules(
                    notification_targets=interface.devices.notification_targets
                )
                assert not r.rows("SELECT * FROM notification_deliveries WHERE device_id='board'")
                page = await (await client.get(path, headers=phone)).json()
                assert page["items"][0]["title"] == "Legacy"
                now += timedelta(hours=1)
                assert (await client.post(details + "read", headers=phone)).status == 404

    asyncio.run(scenario())


def test_v60_migrates_only_delivered_materials(tmp_path: Path) -> None:
    now = datetime(2026, 12, 16, 10, tzinfo=UTC)
    path = tmp_path / "legacy"
    storage = Path(__file__).parents[1] / "src/purin/events/storage"
    with sqlite3.connect(path) as db:
        for filename in ("schema.sql", "support.sql", "client_state.sql"):
            db.executescript((storage / filename).read_text(encoding="utf-8"))
        db.executescript("""
            PRAGMA user_version=60;
            INSERT INTO conversations VALUES('chat','u');
            INSERT INTO support_focus VALUES(
                'f','u','chat',1,'internal','study','book','user_stated','[]','private',
                'finish','paused','user',NULL,2000000000,1);
            INSERT INTO support_focus VALUES(
                'b','u','chat',1,'blocked','other','target','inferred','[]','private',
                'finish','active',NULL,NULL,2000000000,1);
            INSERT INTO support_preferences(user_id,room,target,blocked)
                VALUES('u','chat','category:other',1);
        """)
        for key in ("read", "unread", "blocked", "orphan", "expired", "wrong-room"):
            fid = "b" if key == "blocked" else "f"
            db.execute(
                "INSERT INTO support_artifacts "
                "VALUES(?,'u','chat',?,'news.md','text/markdown',?,?,?)",
                (
                    key,
                    fid,
                    sha256(b"news").hexdigest(),
                    b"news",
                    1 if key == "expired" else 2000000000,
                ),
            )
            if key != "orphan":
                db.execute(
                    "INSERT INTO support_actions VALUES(?,'u',?,?,'run','prepare',1,'News')",
                    (key, "other" if key == "wrong-room" else "chat", fid),
                )
        db.execute("INSERT INTO support_material_state VALUES('read',2,1)")
    db.close()

    with SQLiteStore(path, clock=lambda: now) as store:
        inbox = store.for_you
        data = inbox.overview("u", "chat")
        assert not data["focuses"]
        assert [(row["id"], row["read"], row["archived"]) for row in data["materials"]] == [
            ("read", True, True),
            ("unread", False, False),
        ]
        assert not store._connection.execute("PRAGMA foreign_key_check").fetchall()
        store._connection.execute("DELETE FROM support_artifacts")
        store._connection.execute("DELETE FROM support_actions")
        store._connection.execute("DELETE FROM support_focus")
        assert inbox.overview("u", "chat") == data
        assert inbox.material("u", "chat", "read", "read") == {"content": "news"}
        with pytest.raises(LookupError):
            inbox.material("stranger", "chat", "read", "read")
        inbox.material("u", "chat", "unread", "archive")

    with SQLiteStore(path, clock=lambda: now) as reopened:
        row = reopened.for_you.overview("u", "chat")["materials"][1]
        assert row["archived"] and not row["read"]
        reopened._connection.execute("UPDATE user_materials SET data=x'00' WHERE id='unread'")
        with pytest.raises(ValueError, match="Invalid material"):
            reopened.for_you.material("u", "chat", "unread", "read")
        assert not reopened.for_you.overview("u", "chat")["materials"][1]["read"]


def test_v59_upgrade_keeps_pending_reminders(tmp_path: Path) -> None:
    path = tmp_path / "legacy"
    now = datetime(2026, 12, 16, 10, tzinfo=UTC)
    with SQLiteStore(path, clock=lambda: now) as store:
        store.register_conversation("room", "u")
        plan = store.schedules.schedule_notification(
            user_id="u",
            conversation_id="room",
            notify_at=now + timedelta(minutes=1),
            title="Read",
            body="Chapter two",
            targets=("phone",),
            expires_at=None,
            files=[],
            request_key="one",
            fingerprint="one",
        )
    with sqlite3.connect(path) as db:
        db.executescript("""
            DROP TABLE user_materials;
            DROP TABLE user_followups;
            DROP TABLE notification_actions;
            PRAGMA user_version=59;
        """)
    db.close()
    with SQLiteStore(path, clock=lambda: now) as upgraded:
        r = upgraded.support
        assert r.fetch("PRAGMA user_version")[0] == SCHEMA_VERSION
        assert not r.rows("PRAGMA foreign_key_check")
        assert not r.rows("SELECT * FROM user_materials")
        assert not r.rows("SELECT * FROM user_followups")
        assert not r.rows("SELECT * FROM notification_actions")
        assert r.fetch("SELECT schedule_id FROM scheduled_notifications")[0] == plan["schedule_id"]
