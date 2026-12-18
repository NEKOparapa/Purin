import asyncio
import sqlite3
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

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
                details = url + "/materials/a/"
                assert (await client.post(details + "read", headers=other)).status == 404
                first = await (await client.get(url, headers=phone)).json()
                assert first["materials"][0]["read"] is False
                assert "basis" not in first["focuses"][0]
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
                focus = url + "/focuses/f/"
                assert (await client.post(focus + "1/pause", headers=board)).status == 200
                assert not r.available(r.focus("u", "chat", "f"))
                assert (await client.post(focus + "1/resume", headers=desktop)).status == 409
                assert (await client.post(focus + "2/resume", headers=desktop)).status == 200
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
            DROP TABLE support_material_state;
            DROP TABLE notification_actions;
            PRAGMA user_version=59;
        """)
    db.close()
    with SQLiteStore(path, clock=lambda: now) as upgraded:
        r = upgraded.support
        assert r.fetch("PRAGMA user_version")[0] == 60
        assert not r.rows("PRAGMA foreign_key_check")
        assert not r.rows("SELECT * FROM support_material_state")
        assert not r.rows("SELECT * FROM notification_actions")
        assert r.fetch("SELECT schedule_id FROM scheduled_notifications")[0] == plan["schedule_id"]
