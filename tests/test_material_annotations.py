import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from purin.config.models import HTTPDeviceBinding
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http_routes.common import HTTP_INTERFACE, HTTPError
from purin.interfaces.http_routes.for_you import routes


def _deliver(store: SQLiteStore) -> str:
    store.register_conversation("room", "user")
    with store._transaction():
        return store.for_you.deliver_material(
            "user", "room", name="拍摄.md", summary="镜头", content="先对准镜头。"
        )


def test_annotations_survive_upgrade_archive_and_revision(tmp_path: Path) -> None:
    def connect() -> SQLiteStore:
        return SQLiteStore(tmp_path / "events.db", records_storage_path=tmp_path / "records")

    with connect() as store:
        key = _deliver(store)
        scope = "user", "room", key
        store.for_you.material(*scope, "archive")
        original = store.for_you.entry(*scope)
        with store._transaction():
            store._connection.execute("DROP TABLE material_annotations")
            store._connection.execute("PRAGMA user_version=71")

    with connect() as store:
        feed = store.for_you
        assert feed.annotations(*scope) == []
        [note] = feed.annotations(*scope, action="add", text=" 补光 ", quote="镜头", version=1)
        assert feed.entry(*scope) == original
        assert original["archived"] and not original["read"]
        with store._transaction():
            feed.update_entry(*scope, 1, {"content": "请切换镜头。"})
        with pytest.raises(ValueError, match="material_changed"):
            feed.annotations(*scope, action="add", text="旧版本", version=1)
        assert len(feed.annotations(*scope, action="add", text="新批注", version=2)) == 2

    with connect() as store:
        feed = store.for_you
        feed.material(*scope, "restore")
        notes = {item["material_version"]: item for item in feed.annotations(*scope)}
        assert notes[1] == note
        assert note["quote"] == "镜头" and note["text"] == "补光"
        assert notes[2]["quote"] == ""
        assert feed.material(*scope, "read") == {"content": "请切换镜头。"}
        with pytest.raises(LookupError):
            feed.annotations("different", "room", key)
        with pytest.raises(LookupError):
            feed.annotations("user", "other", key, action="add", text="拒绝", version=2)
        with store._transaction():
            store._connection.execute("UPDATE user_materials SET blocked=1 WHERE id=?", (key,))
        with pytest.raises(LookupError):
            feed.annotations(*scope)
        with store._transaction():
            store._connection.execute("UPDATE user_materials SET blocked=0,expires_at=0")
        with pytest.raises(LookupError):
            feed.annotations(*scope)
        _deliver(store)  # Expired material and its private notes are purged together.
        assert store._connection.execute("SELECT * FROM material_annotations").fetchall() == []


def test_annotations_http_cross_device(tmp_path: Path) -> None:
    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        asyncio.run(_cross_device(store))


async def _cross_device(store: SQLiteStore) -> None:
    key, other = _deliver(store), _deliver(store)
    url = f"/v1/for-you/materials/{key}/annotations"

    @web.middleware
    async def errors(request, handler):
        try:
            return await handler(request)
        except HTTPError as error:
            return web.json_response({"error": error.code}, status=error.status)

    def device(request):
        return HTTPDeviceBinding(
            device_id="device",
            device_type=request.headers.get("Device", "desktop"),
            user_id="user",
            conversation_id=request.headers.get("Room", "room"),
        )

    app = web.Application(middlewares=[errors])
    app[HTTP_INTERFACE] = SimpleNamespace(gateway=SimpleNamespace(store=store), authenticate=device)
    app.add_routes(routes)
    async with TestClient(TestServer(app)) as client:
        mobile = {"Device": "mobile"}
        assert (await client.get(url, headers={"Device": "esp32"})).status == 403
        assert (await client.get(url, headers={"Room": "other"})).status == 404
        change = {"action": "add", "text": "补光", "version": 1}
        for invalid in [
            {"text": "   "},
            {"text": "a" * 4001},
            {"quote": "a" * 8001},
            {"version": True},
            {"action": "list"},
            {"user_id": "other"},
        ]:
            rejected = await client.post(url, json={"change": change | invalid})
            assert rejected.status == 400
        response = await client.post(url, json={"change": change})
        assert response.status == 200
        [note] = (await response.json())["annotations"]
        assert note["version"] == 1
        assert note["text"] == "补光"
        response = await client.get(url, headers=mobile)
        assert "no-store" in response.headers["Cache-Control"]
        assert (await response.json())["annotations"] == [note]
        edit = {"action": "edit", "annotation_id": note["id"], "version": 1, "text": "柔光灯"}
        response = await client.post(url, headers=mobile, json={"change": edit})
        [updated] = (await response.json())["annotations"]
        assert updated["version"] == 2 and updated["text"] == "柔光灯"
        assert (await client.post(url, json={"change": edit})).status == 409
        delete = {"action": "delete", "annotation_id": note["id"], "version": 1}
        assert (await client.post(url, json={"change": delete})).status == 409
        delete["version"] = 2
        assert (await client.post(url.replace(key, other), json={"change": delete})).status == 409
        response = await client.post(url, json={"change": delete})
        assert (await response.json())["annotations"] == []
