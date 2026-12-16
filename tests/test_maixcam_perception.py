import asyncio
import base64
import json
import secrets
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

from aiohttp.test_utils import TestClient, TestServer
from PIL import Image
from pydantic import JsonValue, SecretStr

from purin.agent import AgentContext, AssistantMessage, ModelEvent, ToolContext, ToolResult
from purin.agent.tools.connectors import DeviceConnectorCalls, McpRequest, mcp_tool
from purin.agent.tools.registry import create_background_tools
from purin.config.models import (
    AudioPerceptionSettings,
    HTTPAdminSettings,
    HTTPDeviceSettings,
    HTTPSettings,
    ImageModelSettings,
    ImagePerceptionSettings,
)
from purin.events.core.perception_batch import format_perception_batch
from purin.events.core.perception_display import display_activity
from purin.events.core.perception_rules import is_ambient_audio_noise
from purin.events.core.salience import (
    AMBIENT_AUDIO_POINTS,
    URGENT_AUDIO_POINTS,
    score_activity_item,
)
from purin.events.ingress import EventGateway
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface
from tests.test_perception_salience_timeline import _sample_ogg


class _RoomVisionModel:
    def __init__(self) -> None:
        self.contexts: list[AgentContext] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        self.contexts.append(context)
        yield AssistantMessage("用户正坐在书桌前翻看纸质笔记本，手边有一只马克杯")


class _StubTranscriber:
    def __init__(self, outputs: list[str]) -> None:
        self._outputs = list(outputs)

    async def transcribe(self, _path: Path) -> str:
        return self._outputs.pop(0)


def _jpeg_bytes() -> bytes:
    buf = BytesIO()
    Image.new("RGB", (8, 6), color=(120, 140, 160)).save(buf, format="JPEG")
    return buf.getvalue()


def test_ambient_audio_noise_detector() -> None:
    assert is_ambient_audio_noise("♪ ♫")
    assert is_ambient_audio_noise("[音乐]")
    assert is_ambient_audio_noise("（纯音乐）")
    assert is_ambient_audio_noise("纯音乐，请欣赏")
    assert is_ambient_audio_noise("字幕由 Amara.org 社区提供")
    assert is_ambient_audio_noise("请不吝点赞 订阅 转发 打赏支持明镜与点点栏目")
    assert is_ambient_audio_noise("作词：方文山\n作曲：周杰伦")
    assert not is_ambient_audio_noise("下午四点半记得去拿一下快递")


def test_maixcam_pairing_camera_span_and_ambient_audio(tmp_path: Path) -> None:
    now = datetime(2026, 12, 16, 14, 0, 0, tzinfo=UTC)
    ogg = _sample_ogg()
    jpeg_b64 = base64.b64encode(_jpeg_bytes()).decode("ascii")
    vision_model = _RoomVisionModel()

    async def scenario() -> None:
        with SQLiteStore(tmp_path / "events.db", clock=lambda: now) as store:
            store.register_conversation("room", "u")
            gateway = EventGateway(store)
            settings = HTTPSettings(
                enabled=True,
                admin=HTTPAdminSettings(enabled=True, password_env="PURIN_TEST_ADMIN_PW"),
                devices=[
                    HTTPDeviceSettings(
                        device_id="pc",
                        device_type="desktop",
                        user_id="u",
                        conversation_id="room",
                        token=SecretStr("valid-token-pc"),
                    ),
                    HTTPDeviceSettings(
                        device_id="board",
                        device_type="esp32",
                        user_id="u",
                        conversation_id="room",
                        token=SecretStr("valid-token-board"),
                    ),
                ],
            )
            interface = HTTPInterface(
                settings,
                gateway,
                environ={"PURIN_TEST_ADMIN_PW": "strong-admin-password-123"},
                base_dir=tmp_path,
                audio_settings=AudioPerceptionSettings(enabled=True, storage_path="audio"),
                image_settings=ImagePerceptionSettings(
                    enabled=True,
                    storage_path="images",
                    model=ImageModelSettings(model="stub-vision"),
                ),
                image_model=vision_model,
            )
            interface.audio._transcriber = _StubTranscriber(
                [
                    "字幕由 Amara.org 社区提供",
                    "待会五点出门买点咖啡豆",
                    "开会讨论下周发布计划",
                ]
            )

            assert interface.pairing is not None
            code = interface.pairing.create()
            cam_device_id = f"maixcam-{secrets.token_hex(12)}"
            cam_token = secrets.token_urlsafe(32)
            cam_install = secrets.token_urlsafe(24)

            app = interface.create_app()
            async with TestClient(TestServer(app)) as client:
                # 1) Redeem pairing code as maixcam over trusted loopback HTTPS
                async with client.post(
                    "/v1/devices/pair",
                    headers={
                        "X-Forwarded-Proto": "https",
                        "X-Device-ID": cam_device_id,
                        "X-Device-Platform": "maixcam",
                    },
                    json={
                        "code": code,
                        "token": cam_token,
                        "installation": cam_install,
                        "device_type": "maixcam",
                        "device_name": "书房 MaixCAM",
                    },
                ) as resp:
                    assert resp.status == 200
                    paired_body = await resp.json()
                    assert paired_body["device_id"] == cam_device_id

                cam_auth = {
                    "X-Device-ID": cam_device_id,
                    "Authorization": f"Bearer {cam_token}",
                    "X-Device-Instance": cam_install,
                    "X-Device-Platform": "maixcam",
                    "X-Device-Name": base64.b64encode("书房 MaixCAM".encode()).decode("ascii"),
                }

                # Desktop device cannot post to /v1/perceptions/camera-span
                started = (now - timedelta(minutes=6)).isoformat()
                ended = now.isoformat()
                span_payload: dict[str, Any] = {
                    "event_id": "camspan-001",
                    "occurred_at": ended,
                    "state_key": "camera.presence_span",
                    "value": {
                        "scene": "书房桌面",
                        "device_platform": "maixcam",
                        "device_name": "书房 MaixCAM",
                        "started_at": started,
                        "ended_at": ended,
                        "duration_seconds": 360,
                        "motion_events": 2,
                        "ambient_audio": "music",
                    },
                    "frames": [
                        {
                            "occurred_at": (now - timedelta(minutes=5)).isoformat(),
                            "window_title": "进场",
                            "jpeg_base64": jpeg_b64,
                        }
                    ],
                }
                async with client.post(
                    "/v1/perceptions/camera-span",
                    headers={"X-Device-ID": "pc", "Authorization": "Bearer valid-token-pc"},
                    json=span_payload,
                ) as forbidden_resp:
                    assert forbidden_resp.status == 403

                metadata = {k: v for k, v in span_payload.items() if k != "frames"}
                metadata["value"] = {
                    **span_payload["value"],
                    "visual_observations": [{"occurred_at": ended, "text": "未验证的描述"}],
                }
                for headers, status in (
                    ({"X-Device-ID": "pc", "Authorization": "Bearer valid-token-pc"}, 403),
                    (cam_auth, 400),
                ):
                    async with client.post(
                        "/v1/perceptions", headers=headers, json=metadata
                    ) as res:
                        assert res.status == status
                assert store.received_event(cam_device_id, "camspan-001") is None

                # 2) MaixCAM posts camera.presence_span and background VLM recognizes room frame
                async with client.post(
                    "/v1/perceptions/camera-span",
                    headers=cam_auth,
                    json=span_payload,
                ) as span_resp:
                    assert span_resp.status == 202
                    span_receipt = await span_resp.json()
                    span_event_id = span_receipt["event_id"]

                for _ in range(40):
                    ev = store.get_event(span_event_id)
                    if ev.payload.get("image_recognition") == "ready":
                        break
                    await asyncio.sleep(0.05)
                ev = store.get_event(span_event_id)
                assert ev.payload.get("image_recognition") == "ready"
                assert len(vision_model.contexts) == 1
                assert "房间或桌面环境照片" in vision_model.contexts[0].system_prompt
                assert len(interface.history_files.describe(ev)) == 1

                # 3) MaixCAM posts two VAD audio clips: one ASR music hallucination, one real speech
                audio_base_headers = {
                    **cam_auth,
                    "Content-Type": "audio/ogg",
                    "X-Sample-Count": "16000",
                    "X-Sample-Rate": "16000",
                    "X-Start-Sample": "0",
                    "X-Recording-Elapsed-Samples": "16000",
                }
                async with client.post(
                    "/v1/perceptions/audio",
                    data=ogg,
                    headers={
                        **audio_base_headers,
                        "X-Recording-ID": "no-prefix-session1",
                        "X-Segment-Sequence": "1",
                    },
                ) as hall_resp:
                    assert hall_resp.status == 202
                    hall_id = (await hall_resp.json())["event_id"]

                async with client.post(
                    "/v1/perceptions/audio",
                    data=ogg,
                    headers={
                        **audio_base_headers,
                        "X-Recording-ID": "no-prefix-session1",
                        "X-Segment-Sequence": "2",
                    },
                ) as speech_resp:
                    assert speech_resp.status == 202
                    speech_id = (await speech_resp.json())["event_id"]

                # Manual ESP32 recording remains urgent (100 pts, urgent=True)
                async with client.post(
                    "/v1/perceptions/audio",
                    data=ogg,
                    headers={
                        "X-Device-ID": "board",
                        "Authorization": "Bearer valid-token-board",
                        "Content-Type": "audio/ogg",
                        "X-Recording-ID": "vad-manual-esp32",
                        "X-Segment-Sequence": "1",
                        "X-Start-Sample": "0",
                        "X-Sample-Count": "16000",
                        "X-Sample-Rate": "16000",
                        "X-Recording-Elapsed-Samples": "16000",
                    },
                ) as esp_resp:
                    assert esp_resp.status == 202
                    esp_id = (await esp_resp.json())["event_id"]

                for _ in range(40):
                    s1 = store.perception_audio_status(hall_id)
                    s2 = store.perception_audio_status(speech_id)
                    s3 = store.perception_audio_status(esp_id)
                    if (
                        s1["status"] == "filtered"
                        and s2["status"] == "ready"
                        and s3["status"] == "ready"
                    ):
                        break
                    await asyncio.sleep(0.05)

                assert store.perception_audio_status(hall_id)["filter_reason"] == (
                    "audio_ambient_noise"
                )
                assert store.perception_audio_status(speech_id)["transcript"] == (
                    "待会五点出门买点咖啡豆"
                )

                # Verify salience scoring & batch formatting
                zone = ZoneInfo("Asia/Shanghai")
                state = await store.perception_agent.refresh_bucket("u")
                _, page = store.perception_agent.pending_page(
                    "u", after_seq=0, through_seq=state.scored_seq
                )
                by_id = {entry.item.activity_id: entry for entry in page}
                assert hall_id not in by_id
                assert speech_id in by_id
                assert esp_id in by_id
                assert score_activity_item(by_id[speech_id].item) == (AMBIENT_AUDIO_POINTS, False)
                assert score_activity_item(by_id[esp_id].item) == (URGENT_AUDIO_POINTS, True)

                entries = [
                    (
                        row.item,
                        display_activity(
                            row.item,
                            row.line,
                            zone,
                            threshold=row.dwell_threshold,
                            deduct_short=row.deduct_short,
                        ),
                    )
                    for row in page
                ]
                batch = format_perception_batch(entries, zone)
                assert "MaixCAM" in batch.text
                assert "空间驻留 · 书房桌面 6分" in batch.text
                assert "动作变化 2 次" in batch.text
                assert "环境音为外放音乐/媒体" in batch.text
                assert "翻看纸质笔记本" in batch.text
                assert "待会五点出门买点咖啡豆" in batch.text
                assert "环境语音（说话者未确认）" in batch.text
                assert "Amara.org" not in batch.text

    asyncio.run(scenario())


def test_maixcam_live_tools_and_receipts(tmp_path: Path) -> None:
    camera = "maixcam-" + "a" * 24
    auth = {"Authorization": "Bearer camera-token", "X-Device-ID": camera}
    pc = {"Authorization": "Bearer desktop-token", "X-Device-ID": "desktop"}
    names = ["maixcam_snapshot", "maixcam_listen"]
    claim_path = "/v1/terminal-tools/claim"
    vision = _RoomVisionModel()

    async def scenario() -> None:
        now = datetime(2026, 12, 16, 14, 0, 0, tzinfo=UTC)
        with SQLiteStore(tmp_path / "live.db", clock=lambda: now) as store:
            store.register_conversation("room", "u")
            settings = HTTPSettings(
                enabled=True,
                devices=[
                    HTTPDeviceSettings(
                        device_id=camera,
                        device_type="maixcam",
                        user_id="u",
                        conversation_id="room",
                        token=SecretStr("camera-token"),
                    ),
                    HTTPDeviceSettings(
                        device_id="desktop",
                        device_type="desktop",
                        user_id="u",
                        conversation_id="room",
                        token=SecretStr("desktop-token"),
                    ),
                ],
            )
            interface = HTTPInterface(
                settings,
                EventGateway(store),
                base_dir=tmp_path,
                audio_settings=AudioPerceptionSettings(enabled=True, storage_path="audio"),
                image_settings=ImagePerceptionSettings(
                    enabled=True,
                    storage_path="images",
                    model=ImageModelSettings(model="stub-vision"),
                ),
                image_model=vision,
            )
            calls = DeviceConnectorCalls(
                store, "room", interface.devices.active, interface.device_capabilities, lambda: None
            )
            tool = mcp_tool(store, "room", interface.connectors, calls)

            async def search() -> set[str]:
                result = await tool.execute(
                    McpRequest(action="search", query="maixcam"), ToolContext("search", 1, "live")
                )
                return {item["tool"] for item in json.loads(result.content)["matches"]}

            async def invoke(name: str, key: str, args: dict[str, JsonValue]) -> ToolResult:
                return await tool.execute(
                    McpRequest(
                        action="call", provider=f"purin:{name}@{camera}", tool=name, args=args
                    ),
                    ToolContext(key, 1, "live"),
                )

            async with TestClient(TestServer(interface.create_app())) as client:

                async def claim(tools: list[str], active_ms: int = 60000) -> dict[str, Any]:
                    async with client.post(
                        claim_path, headers=auth, json={"tools": tools, "active_ms": active_ms}
                    ) as res:
                        assert res.status == 200, await res.text()
                        payload = await res.json()
                        assert isinstance(payload, dict)
                        return payload

                assert (await claim([]))["call"] is None
                assert not await search()
                assert (await invoke(names[0], "off", {})).is_error
                async with client.post(claim_path, headers=pc, json={"tools": names}) as res:
                    assert res.status == 403
                assert (await claim(names[:1]))["audio_enabled"]
                assert await search() == {names[0]}
                assert (await claim(names))["vision_enabled"]
                assert await search() == set(names)
                assert interface.devices.notification_targets("u", "room") == {"desktop"}
                background = create_background_tools(
                    store,
                    "u",
                    "room",
                    timezone="Asia/Shanghai",
                    workspace=tmp_path,
                    devices=interface.device_service.bindings,
                    connectors=interface.connectors,
                )
                bg_mcp = next(t for t in background if t.name == "Mcp")
                matches = await bg_mcp.execute(
                    McpRequest(action="search", query="maixcam"), ToolContext("bg", 1, "bg")
                )
                assert json.loads(matches.content)["matches"] == []
                for seconds in (True, "1", 0, 11):
                    assert (await invoke(names[1], "bad", {"seconds": seconds})).is_error
                assert (await invoke(names[0], "bad", {"seconds": 1})).is_error

                for name in names:
                    photo = name == names[0]
                    result = await invoke(name, name, {} if photo else {"seconds": 1})
                    assert not result.is_error, result.content
                    key = json.loads(result.content)["result"]["id"]
                    call = (await claim(names))["call"]
                    assert call["id"] == key and call["tool"] == name
                    assert (await claim(names))["call"] is None
                    path = f"/v1/terminal-tools/{key}/capture"
                    headers = {
                        **auth,
                        "X-Claim-Token": call["claim_token"],
                        "Content-Type": "image/jpeg" if photo else "application/octet-stream",
                    }
                    media = _jpeg_bytes() if photo else bytes(32000)
                    async with client.post(path, headers={**headers, **pc}, data=media) as res:
                        assert res.status == 403
                    async with client.post(
                        path, headers={**headers, "X-Claim-Token": "wrong"}, data=media
                    ) as res:
                        assert res.status == 404
                    async with client.post(path, headers=headers, data=b"bad") as res:
                        assert res.status == 400
                    async with client.post(
                        f"/v1/terminal-tools/{key}/result",
                        headers=auth,
                        json={
                            "status": "succeeded",
                            "claim_token": call["claim_token"],
                            "stdout": "forged",
                            "stderr": "",
                            "exit_code": 0,
                            "truncated": False,
                        },
                    ) as res:
                        assert res.status == 400
                    with patch.object(
                        interface.chat_asr,
                        "transcribe_parts",
                        AsyncMock(return_value="窗边有鸟叫。"),
                    ) as asr:
                        async with client.post(path, headers=headers, data=media) as res:
                            assert res.status == 200, await res.text()
                        assert asr.await_count == int(not photo)
                    async with client.post(path, headers=headers, data=media) as res:
                        assert res.status == 404
                    receipt = await tool.execute(
                        McpRequest(
                            action="call",
                            provider="purin:receipts",
                            tool="get_call_result",
                            args={"id": key},
                        ),
                        ToolContext("read", 1, "live"),
                    )
                    record = json.loads(receipt.content)["result"]
                    assert record["status"] == "succeeded"
                    assert ("翻看纸质笔记本" if photo else "窗边有鸟叫") in record["stdout"]
                assert len(vision.contexts) == 1

                pending = await invoke(names[0], "before-pause", {})
                assert not pending.is_error
                async with client.post(
                    claim_path, headers=auth, json={"tools": names, "sensing": "paused"}
                ) as res:
                    assert (await res.json())["call"] is None
                assert interface.device_capabilities.sensing(camera) == "paused"
                assert not await search()
                now += timedelta(seconds=3)
                assert (await claim(names, 1000))["call"] is None
                now += timedelta(seconds=16)
                assert (await claim(names))["call"] is None

    asyncio.run(scenario())
    assert not list(tmp_path.rglob("*.jpg"))
    assert not list(tmp_path.rglob("*.wav"))
