import asyncio
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from purin.agent import ToolContext
from purin.agent.tools.registry import create_conversation_tools
from purin.agent.tools.support import SupportSession
from purin.agent.workspace import Workspaces
from purin.config.models import HTTPDeviceBinding, SupportAgentSettings
from purin.events.integrations.connectors import ConnectorManager
from purin.events.runtime.support_worker import SupportWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http_routes.common import HTTP_INTERFACE, HTTPError
from purin.interfaces.http_routes.for_you import routes


def test_workspace_to_material_download_and_chat(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "data.db") as store:
        store.register_conversation("room", "u")
        asyncio.run(_exercise(store, tmp_path))


async def _exercise(store, root):
    spaces = Workspaces(root / "workspaces")
    support = spaces.for_role("u", "support").path
    main = spaces.for_role("u", "main").path
    store.support.configure(SupportAgentSettings(), {"u"})
    worker = SupportWorker(store, {}, None)
    worker.workspaces = spaces
    stage = SupportSession(store.support, "u", "room", store.support.state("u")["policy_epoch"])
    registry = {
        support: worker.tools(stage),
        main: create_conversation_tools(
            store,
            "room",
            timezone=store.timezone,
            workspace=main,
            vault=None,
            reply_device_id=lambda: None,
            devices=None,
            connectors=ConnectorManager(),
        ),
    }
    (support / "作品").mkdir(parents=True)
    video = support / "作品" / "片段.mp4"
    data = bytes(range(256)) * 40000
    video.write_bytes(data)
    (support / "演示.zip").write_bytes(b"PK")
    (main / "private").write_bytes(b"private")
    (support / "same").hardlink_to(main / "private")

    async def call(folder, op, fail=False, **kwargs):
        tools = [t for t in registry[folder] if t.name.startswith("user_inbox_")]
        assert len(tools) == 3
        tool = next(t for t in tools if t.name == "user_inbox_" + op)
        result = await tool.execute(tool.parameters(**kwargs), ToolContext("task", 1))
        assert bool(result.is_error) == fail, result
        if not fail:
            return json.loads(result.content)

    fields = dict(name="介绍.md", summary="摘要", content="视频与压缩包")
    for path in ["../main/private", str(main / "private"), "same", "作品", "missing"]:
        await call(support, "write", True, **fields, attachments=[path])
    assert store.for_you.overview("u", "room")["materials"] == []
    paths = ["作品/片段.mp4", "演示.zip"]
    entry = await call(support, "write", **fields, attachments=paths)
    key = entry["id"]
    files = entry["attachments"]
    video.unlink()
    assert files[0]["size"] == len(data) and files[0]["sha256"] == hashlib.sha256(data).hexdigest()
    assert (await call(main, "read", id=key))["attachments"] == files
    recovered = await call(main, "read", id=key, attachment_id=files[0]["id"])
    assert (main / recovered["path"]).read_bytes() == data
    second = await call(main, "write", **fields, attachments=[recovered["path"]])
    assert len(list(store.for_you.files.root.glob("*.blob"))) == 2
    await call(main, "edit", id=key, expected_version=1, summary="更新")
    await call(main, "edit", True, id=key, expected_version=1, attachments=[])
    assert (await call(main, "read", id=key))["attachments"] == files

    @web.middleware
    async def errors(request, handler):
        try:
            return await handler(request)
        except HTTPError as error:
            return web.json_response({"error": error.code}, status=error.status)

    def device(request):
        return HTTPDeviceBinding(
            device_id="d",
            device_type=request.headers.get("Device", "desktop"),
            user_id=request.headers.get("Account", "u"),
            conversation_id=request.headers.get("Room", "room"),
        )

    app = web.Application(middlewares=[errors])
    app[HTTP_INTERFACE] = SimpleNamespace(gateway=SimpleNamespace(store=store), authenticate=device)
    app.add_routes(routes)
    prefix = f"/v1/for-you/materials/{key}"
    url = prefix + "/files/" + files[0]["id"]
    async with TestClient(TestServer(app)) as client:
        detail = await (await client.post(prefix + "/read")).json()
        assert detail["version"] == 2 and detail["attachments"] == files
        assert (await client.get(url, headers={"Account": "other"})).status == 404
        assert (await client.get(url, headers={"Room": "other"})).status == 404
        assert (await client.get(url, headers={"Device": "esp32"})).status == 403
        assert (await client.get(url.replace(key, second["id"]))).status == 404
        assert (await client.get(url, headers={"Range": "bytes=999999999-"})).status == 416
        part = await client.get(url, headers={"Range": "bytes=5000000-", "Device": "mobile"})
        assert part.status == 206 and await part.read() == data[5000000:]
        assert part.headers["X-Content-SHA256"] == files[0]["sha256"]
        assert part.headers["Content-Disposition"].startswith("attachment;")
        assert (await client.post(prefix + "/chat-file", json={"version": 1})).status == 409
        doc = await (await client.post(prefix + "/chat-file", json={"version": 2})).json()
        scope = "u", "room", doc["id"]
        assert files[0]["id"] in store.chat_files.markdown(scope)
        assert store.chat_files.original(scope) == fields["content"].encode()
        store.for_you.material("u", "room", key, "archive")
        assert await (await client.get(url)).read() == data
        await call(main, "edit", id=key, expected_version=2, attachments=[])
        assert (await client.get(url)).status == 404
        store.for_you.files.collect()
        assert len(list(store.for_you.files.root.glob("*.blob"))) == 1
        with store._transaction():
            store._connection.execute("UPDATE user_materials SET expires_at=0")
        store.for_you.files.collect()
        assert not list(store.for_you.files.root.glob("*.blob"))
