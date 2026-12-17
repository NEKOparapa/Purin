import asyncio
import base64
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import Any

from aiohttp.test_utils import TestClient, TestServer
from PIL import Image
from pydantic import SecretStr

from purin.agent import AgentContext, AssistantMessage, ModelEvent
from purin.agent.core.types import ImageMessage
from purin.config.models import (
    HTTPDeviceSettings,
    HTTPSettings,
    ImagePerceptionSettings,
)
from purin.events.ingress import EventGateway
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.desktop_window import _parse_batch_descriptions
from purin.interfaces.http import HTTPInterface


def _colored_jpeg_b64(rgb: tuple[int, int, int]) -> str:
    buf = BytesIO()
    Image.new("RGB", (12, 8), color=rgb).save(buf, format="JPEG")
    return base64.b64encode(buf.getvalue()).decode("ascii")


class _ScriptedVisionModel:
    def __init__(self, responses: list[str | Exception]) -> None:
        self.contexts: list[AgentContext] = []
        self._responses = list(responses)

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        self.contexts.append(context)
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        yield AssistantMessage(item)


def test_parse_batch_descriptions_variants() -> None:
    assert _parse_batch_descriptions(
        "[1] 打开编辑器查看代码\n[2] 切换终端运行测试\n[3] 全部用例通过",
        [0, 1, 2],
    ) == {
        0: "打开编辑器查看代码",
        1: "切换终端运行测试",
        2: "全部用例通过",
    }

    assert _parse_batch_descriptions(
        "【1】进入书房坐下\n桌上有笔记本与水杯\n【2】翻开笔记本开始书写",
        [4, 5],
    ) == {
        4: "进入书房坐下 桌上有笔记本与水杯",
        5: "翻开笔记本开始书写",
    }

    assert _parse_batch_descriptions(
        "图1：浏览配置说明顶部\n图2：向下滚动到密钥段落",
        [0, 1],
    ) == {
        0: "浏览配置说明顶部",
        1: "向下滚动到密钥段落",
    }

    assert _parse_batch_descriptions(
        "用户在同一次停留中先后修改了配置并在终端完成了测试验证。",
        [0, 1, 2],
    ) == {
        0: "用户在同一次停留中先后修改了配置并在终端完成了测试验证。",
    }


def test_desktop_window_batch_recognizes_related_frames_in_single_call(tmp_path: Path) -> None:
    now = datetime(2026, 12, 17, 10, 0, 0, tzinfo=UTC)
    frame_a = _colored_jpeg_b64((200, 60, 60))
    frame_b = _colored_jpeg_b64((60, 200, 60))
    frame_c = _colored_jpeg_b64((60, 60, 200))

    vision_model = _ScriptedVisionModel(
        [
            "[1] 在 VS Code 打开 desktop_window.py 查看单帧识别循环\n"
            "[2] 切至 desktop.py 修改队列按同一批次合并读取\n"
            "[3] 终端执行 pytest 验证多图关联识别全部通过"
        ]
    )

    async def scenario() -> None:
        with SQLiteStore(tmp_path / "events.db", clock=lambda: now) as store:
            store.register_conversation("room", "u")
            gateway = EventGateway(store)
            settings = HTTPSettings(
                enabled=True,
                devices=[
                    HTTPDeviceSettings(
                        device_id="pc",
                        device_type="desktop",
                        user_id="u",
                        conversation_id="room",
                        token=SecretStr("valid-token-pc"),
                    )
                ],
            )
            interface = HTTPInterface(
                settings,
                gateway,
                image_settings=ImagePerceptionSettings(enabled=True, storage_path="images"),
                image_model=vision_model,
                base_dir=tmp_path,
            )
            started = (now - timedelta(minutes=3)).isoformat()
            t1 = (now - timedelta(minutes=2, seconds=30)).isoformat()
            t2 = (now - timedelta(minutes=1, seconds=20)).isoformat()
            t3 = (now - timedelta(seconds=15)).isoformat()
            ended = now.isoformat()

            payload: dict[str, Any] = {
                "event_id": "visit-batch-001",
                "occurred_at": ended,
                "state_key": "desktop.window_span",
                "value": {
                    "foreground_app": "Code.exe",
                    "device_platform": "windows",
                    "device_name": "Workstation",
                    "started_at": started,
                    "ended_at": ended,
                    "duration_seconds": 180,
                    "work_objects": [
                        {
                            "occurred_at": started,
                            "ended_at": ended,
                            "window_title": "desktop_window.py - Purin - Visual Studio Code",
                        }
                    ],
                },
                "frames": [
                    {
                        "occurred_at": t1,
                        "window_title": "desktop_window.py - Purin - Visual Studio Code",
                        "jpeg_base64": frame_a,
                    },
                    {
                        "occurred_at": t2,
                        "window_title": "desktop.py - Purin - Visual Studio Code",
                        "jpeg_base64": frame_b,
                    },
                    {
                        "occurred_at": t3,
                        "window_title": "pytest - Purin - Visual Studio Code",
                        "jpeg_base64": frame_c,
                    },
                ],
            }

            async with TestClient(TestServer(interface.create_app())) as client:
                async with client.post(
                    "/v1/perceptions/desktop-window",
                    headers={"X-Device-ID": "pc", "Authorization": "Bearer valid-token-pc"},
                    json=payload,
                ) as resp:
                    assert resp.status == 202
                    event_id = (await resp.json())["event_id"]

                for _ in range(40):
                    ev = store.get_event(event_id)
                    if ev.payload.get("image_recognition") == "ready":
                        break
                    await asyncio.sleep(0.05)

                ev = store.get_event(event_id)
                assert ev.payload.get("image_recognition") == "ready"
                # All 3 screenshots in the batch were sent together in a single LLM request.
                assert len(vision_model.contexts) == 1
                ctx = vision_model.contexts[0]
                assert "同一连续应用停留批次" in ctx.system_prompt
                assert len(ctx.messages) == 1
                msg = ctx.messages[0]
                assert isinstance(msg, ImageMessage)
                assert msg.images == (
                    f"data:image/jpeg;base64,{frame_a}",
                    f"data:image/jpeg;base64,{frame_b}",
                    f"data:image/jpeg;base64,{frame_c}",
                )
                assert "共 3 张关联截图" in msg.text
                assert "[1]" in msg.text and "[2]" in msg.text and "[3]" in msg.text

                observations = ev.payload["value"]["visual_observations"]
                assert observations == [
                    {
                        "frame_index": 0,
                        "occurred_at": t1,
                        "window_title": "desktop_window.py - Purin - Visual Studio Code",
                        "text": "在 VS Code 打开 desktop_window.py 查看单帧识别循环",
                    },
                    {
                        "frame_index": 1,
                        "occurred_at": t2,
                        "window_title": "desktop.py - Purin - Visual Studio Code",
                        "text": "切至 desktop.py 修改队列按同一批次合并读取",
                    },
                    {
                        "frame_index": 2,
                        "occurred_at": t3,
                        "window_title": "pytest - Purin - Visual Studio Code",
                        "text": "终端执行 pytest 验证多图关联识别全部通过",
                    },
                ]

                visual_row = store._connection.execute(
                    "SELECT content FROM activity_items WHERE activity_id=?",
                    (event_id + ":visual",),
                ).fetchone()
                assert visual_row is not None
                assert "单帧识别循环" in visual_row[0]
                assert "按同一批次合并读取" in visual_row[0]
                assert "多图关联识别全部通过" in visual_row[0]

    asyncio.run(scenario())


def test_camera_batch_retries_together_and_handles_holistic_fallback(tmp_path: Path) -> None:
    now = datetime(2026, 12, 17, 11, 0, 0, tzinfo=UTC)
    frame_1 = _colored_jpeg_b64((90, 110, 130))
    frame_2 = _colored_jpeg_b64((130, 110, 90))

    vision_model = _ScriptedVisionModel(
        [
            RuntimeError("upstream temporary timeout"),
            "用户进场后在书桌前坐下，翻开纸质笔记本持续记录",
        ]
    )

    async def scenario() -> None:
        nonlocal now
        with SQLiteStore(tmp_path / "events.db", clock=lambda: now) as store:
            store.register_conversation("room", "u")
            gateway = EventGateway(store)
            settings = HTTPSettings(
                enabled=True,
                devices=[
                    HTTPDeviceSettings(
                        device_id="cam",
                        device_type="maixcam",
                        user_id="u",
                        conversation_id="room",
                        token=SecretStr("valid-token-cam"),
                    )
                ],
            )
            interface = HTTPInterface(
                settings,
                gateway,
                image_settings=ImagePerceptionSettings(enabled=True, storage_path="images"),
                image_model=vision_model,
                base_dir=tmp_path,
            )
            started = (now - timedelta(minutes=4)).isoformat()
            t1 = (now - timedelta(minutes=3)).isoformat()
            t2 = (now - timedelta(minutes=1)).isoformat()
            ended = now.isoformat()
            payload: dict[str, Any] = {
                "event_id": "cam-batch-001",
                "occurred_at": ended,
                "state_key": "camera.presence_span",
                "value": {
                    "scene": "书房桌面",
                    "device_platform": "maixcam",
                    "device_name": "书房 MaixCAM",
                    "started_at": started,
                    "ended_at": ended,
                    "duration_seconds": 240,
                    "motion_events": 2,
                },
                "frames": [
                    {"occurred_at": t1, "window_title": "进场", "jpeg_base64": frame_1},
                    {"occurred_at": t2, "window_title": "动作变化", "jpeg_base64": frame_2},
                ],
            }

            async with TestClient(TestServer(interface.create_app())) as client:
                async with client.post(
                    "/v1/perceptions/camera-span",
                    headers={"X-Device-ID": "cam", "Authorization": "Bearer valid-token-cam"},
                    json=payload,
                ) as resp:
                    assert resp.status == 202
                    event_id = (await resp.json())["event_id"]

                for _ in range(40):
                    ev = store.get_event(event_id)
                    if ev.payload.get("image_recognition") == "retrying":
                        break
                    await asyncio.sleep(0.05)

                ev = store.get_event(event_id)
                assert ev.payload.get("image_recognition") == "retrying"
                queued = store._connection.execute(
                    "SELECT frame_index,attempts FROM desktop_vision_queue "
                    "WHERE event_id=? ORDER BY frame_index",
                    (event_id,),
                ).fetchall()
                assert [(r[0], r[1]) for r in queued] == [(0, 1), (1, 1)]

                # Advance clock past the 5s retry delay and wake the reader.
                now = now + timedelta(seconds=6)
                interface.desktop_windows.wake.set()

                for _ in range(40):
                    ev = store.get_event(event_id)
                    if ev.payload.get("image_recognition") == "ready":
                        break
                    await asyncio.sleep(0.05)

                ev = store.get_event(event_id)
                assert ev.payload.get("image_recognition") == "ready"
                assert len(vision_model.contexts) == 2
                retry_msg = vision_model.contexts[1].messages[0]
                assert isinstance(retry_msg, ImageMessage)
                assert len(retry_msg.images) == 2
                assert store.desktop.next_desktop_frames() is None
                # Unnumbered holistic text is recorded once without duplication.
                assert ev.payload["value"]["visual_observations"] == [
                    {
                        "frame_index": 0,
                        "occurred_at": t1,
                        "window_title": "进场",
                        "text": "用户进场后在书桌前坐下，翻开纸质笔记本持续记录",
                    }
                ]

    asyncio.run(scenario())
