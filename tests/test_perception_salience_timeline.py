import asyncio
import base64
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer
from PIL import Image

from purin.agent import AgentContext, AssistantMessage, ModelEvent
from purin.config.models import (
    AudioPerceptionSettings,
    HTTPAdminSettings,
    HTTPDeviceSettings,
    HTTPSettings,
    PerceptionAgentSettings,
)
from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.audio import _OGG_CRC, validate_recording
from purin.interfaces.http import HTTPInterface
from purin.memory import MemoryVault


def _ogg_page(
    body: bytes, *, granule: int, seq: int, flags: int, serial: int = 0x12345678
) -> bytes:
    segments: list[int] = []
    remaining = len(body)
    while remaining >= 255:
        segments.append(255)
        remaining -= 255
    segments.append(remaining)
    lacing = bytes(segments)
    header = bytearray(27)
    header[0:5] = b"OggS\x00"
    header[5] = flags
    header[6:14] = granule.to_bytes(8, "little")
    header[14:18] = serial.to_bytes(4, "little")
    header[18:22] = seq.to_bytes(4, "little")
    header[26] = len(lacing)
    page = bytearray(bytes(header) + lacing + body)
    crc = 0
    for value in page:
        crc = ((crc << 8) & 0xFFFFFFFF) ^ _OGG_CRC[(crc >> 24) ^ value]
    page[22:26] = crc.to_bytes(4, "little")
    return bytes(page)


def _sample_ogg(samples_16k: int = 16000) -> bytes:
    pre_skip = 312
    opus_head = (
        b"OpusHead"
        + bytes([1, 1])
        + pre_skip.to_bytes(2, "little")
        + (16000).to_bytes(4, "little")
        + (0).to_bytes(2, "little")
        + bytes([0])
    )
    vendor = b"purin-test"
    opus_tags = b"OpusTags" + len(vendor).to_bytes(4, "little") + vendor + (0).to_bytes(4, "little")
    audio_packet = b"\xf8\xff\xfe"
    return b"".join(
        [
            _ogg_page(opus_head, granule=0, seq=0, flags=2),
            _ogg_page(opus_tags, granule=0, seq=1, flags=0),
            _ogg_page(audio_packet, granule=samples_16k * 3 + pre_skip, seq=2, flags=4),
        ]
    )


class _StubPerceptionModel:
    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        yield AssistantMessage(
            text=(
                "<shared_blackboard_md>\n- 用户刚上传了一段语音备忘并在阅读。\n"
                "</shared_blackboard_md>\n"
                "<daily_summary>语音备忘与电子书阅读</daily_summary>\n"
                "<daily_overview>\n- 阅读《三体》并录制语音片段。\n</daily_overview>\n"
                '<daily_entry mode="append">\n'
                "- **10:00 - 10:05 [ESP32 · 阅读与录音]**：记录电子书进度与语音备忘。\n"
                "</daily_entry>"
            )
        )


class _StubTranscriber:
    def __init__(self, transcripts: list[str]) -> None:
        self._transcripts = list(transcripts)

    async def transcribe(self, path: Path) -> str:
        assert await asyncio.to_thread(path.is_file)
        return self._transcripts.pop(0)


def test_offline_reader_books_and_bucket_anchor() -> None:
    async def scenario() -> None:
        with SQLiteStore() as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="reader", user_id="local"))
            gateway.register_conversation("main", "local")
            reader = gateway.perception.connect("reader", conversation_id="main")
            repository = store.perception_agent
            for hour, book_id, kind in (
                (11, "A", "txt"),
                (10, "B", "txt"),
                (9, "A", "agent"),
                (12, "A", "txt"),  # Unchanged progress for the same book.
            ):
                receipt = await reader.observe(
                    "reader.progress",
                    {"book_id": book_id, "format": kind, "offset_bytes": 10},
                    occurred_at=datetime(2026, 12, 8, hour, tzinfo=UTC),
                    producer_event_id=f"read-{hour}",
                )
                assert receipt.perception_changed == (hour != 12)
            assert len(store.list_states(user_id="local", conversation_id="main")) == 3
            state = await repository.refresh_bucket("local", threshold=3, routine_batch_cap=3)
            assert state.bucket_score == 3
            _, activities = repository.pending_page(
                "local", after_seq=0, through_seq=state.scored_seq
            )
            anchor = next(a.seq for a in activities if a.item.occurred_at.hour == 10)
            assert repository.threshold_anchor(state, 3) == anchor
            # More credit during debounce must not move the original crossing.
            await reader.observe(
                "reader.progress", {"book_id": "C", "format": "txt", "offset_bytes": 15},
                producer_event_id="another-book",
            )
            state = await repository.refresh_bucket("local", threshold=3)
            assert state.bucket_score == 5
            assert repository.threshold_anchor(state, 3) == anchor
            repository.acknowledge("local", state.scored_seq)
            await reader.observe("device.status", "idle", producer_event_id="device-idle")
            state = await repository.refresh_bucket("local", threshold=2)
            assert repository.threshold_anchor(state, 2) == state.scored_seq

    asyncio.run(scenario())


def test_late_media_receipts_keep_files_and_pending_jobs(tmp_path: Path) -> None:
    now = datetime(2026, 12, 8, 12, tzinfo=UTC)
    ogg = _sample_ogg()
    image = BytesIO()
    Image.new("RGB", (2, 2)).save(image, format="JPEG")
    jpeg = image.getvalue()

    async def scenario() -> None:
        nonlocal now
        with SQLiteStore(tmp_path / "events.db", clock=lambda: now) as store:
            gateway = EventGateway(store)
            settings = HTTPSettings(enabled=True, devices=[
                HTTPDeviceSettings(device_id=device, device_type=device_type, user_id="u",
                                   conversation_id="room", token="valid-token-" + device)
                for device, device_type in (("board", "esp32"), ("pc", "desktop"))
            ])
            interface = HTTPInterface(
                settings, gateway, base_dir=tmp_path,
                audio_settings=AudioPerceptionSettings(enabled=True, storage_path="audio"),
            )
            # Keep the original recognition jobs pending across the real trigger.
            interface.audio._transcriber = None
            wakes = []
            gateway.subscribe_wakeups(lambda source, user: wakes.append((source, user)))
            async with TestClient(TestServer(interface.create_app())) as client:
                audio_headers = {
                    "X-Device-ID": "board", "Authorization": "Bearer valid-token-board",
                    "Content-Type": "audio/ogg", "X-Segment-Sequence": "1",
                    "X-Start-Sample": "0", "X-Sample-Count": "16000", "X-Sample-Rate": "16000",
                    "X-Recording-Elapsed-Samples": str(3600 * 16000),
                }
                trigger_source_time = now - timedelta(minutes=30)

                async def audio(recording: str) -> dict:
                    async with client.post(
                        "/v1/perceptions/audio", data=ogg,
                        headers={**audio_headers, "X-Recording-ID": recording},
                    ) as response:
                        assert response.status == 202
                        return await response.json()

                async def window(producer: str) -> dict:
                    ended = trigger_source_time
                    if producer == "late":
                        ended -= timedelta(minutes=1)
                    frame_time = ended.isoformat()
                    async with client.post(
                        "/v1/perceptions/desktop-window",
                        headers={"X-Device-ID": "pc", "Authorization": "Bearer valid-token-pc"},
                        json={
                            "event_id": producer, "state_key": "desktop.window_span",
                            "occurred_at": frame_time,
                            "value": {"started_at": (ended - timedelta(minutes=6)).isoformat(),
                                      "ended_at": frame_time, "foreground_app": "Editor",
                                      "duration_seconds": 360},
                            "frames": [{"occurred_at": frame_time,
                                        "jpeg_base64": base64.b64encode(jpeg).decode("ascii")}],
                        },
                    ) as response:
                        assert response.status == 202
                        return await response.json()

                first_audio = await audio("early")
                first_window = await window("early")
                assert first_audio["status"] == "pending"
                state = await store.perception_agent.refresh_bucket("u", threshold=5)
                assert state.bucket_score == 5
                with store.perception_agent.track_page(
                    "u", after_seq=0, through_seq=state.scored_seq, bucket_score=5,
                    threshold=5, anchor_seq=state.scored_seq,
                ):
                    pass
                now += timedelta(minutes=1)
                wakes.clear()
                interface.audio.wake.clear()
                interface.desktop_windows.wake.clear()
                late_audio = await audio("late")
                late_window = await window("late")
                assert late_audio["status"] == "filtered" and not late_audio["duplicate"]
                assert not late_window["duplicate"]
                assert not wakes and not interface.audio.wake.is_set()
                assert not interface.desktop_windows.wake.is_set()
                assert await audio("late") == {**late_audio, "duplicate": True}
                assert await window("late") == {**late_window, "duplicate": True}
                async with client.get("/v1/perceptions/audio/" + late_audio["event_id"],
                                      headers=audio_headers) as response:
                    status = await response.json()
                    assert status["status"] == "filtered" and status["transcript"] is None
                    assert status["filter_reason"] == "before_perception_trigger"

                # A crash between committing the journal and clearing its upload intent
                # must preserve the filtered visit's frames during recovery.
                saved = store.get_event(late_window["event_id"])
                assert saved.correlation_id is not None
                assert store.desktop.begin_frame_upload("u", "pc", "late", saved.correlation_id)
                await interface.desktop_windows.recover(interface.create_app())
                assert not store.desktop.pending_frame_uploads()
                for receipt, data, media_status in (
                    (late_audio, ogg, "audio_transcription"),
                    (late_window, jpeg, "image_recognition"),
                ):
                    event = store.get_event(receipt["event_id"])
                    assert event.payload[media_status] == "filtered"
                    (file,) = interface.history_files.describe(event)
                    attachment = interface.history_files.resolve(store, "u", "room", file["id"])
                    assert attachment.path.read_bytes() == data

                # A retry of a previously accepted segment still observes its outstanding job.
                assert await audio("early") == {**first_audio, "duplicate": True}
                interface.audio._transcriber = _StubTranscriber(["original transcript"])
                assert await interface.audio.process_once()
                assert not await interface.audio.process_once()
                assert store.perception_audio_status(first_audio["event_id"])["status"] == "ready"
                job = store.desktop.next_desktop_frame()
                assert job and job[0].event_id == first_window["event_id"]
                assert store.desktop.record_desktop_frame(first_window["event_id"], 0, "Editor")
                assert store.desktop.next_desktop_frame() is None

    asyncio.run(scenario())


def test_perception_salience_audio_and_trigger_nodes(tmp_path: Path) -> None:
    ogg_data = _sample_ogg(16000)
    validate_recording(ogg_data, 16000)

    now = datetime(2026, 12, 8, 2, 0, 0, tzinfo=UTC)

    def advance(seconds: float) -> datetime:
        nonlocal now
        now = now + timedelta(seconds=seconds)
        return now

    async def scenario() -> None:
        with SQLiteStore(clock=lambda: now, records_storage_path=tmp_path / "records") as store:
            gateway = EventGateway(store)
            vault = MemoryVault(tmp_path / "vault", timezone="Asia/Shanghai")
            vault.initialize()
            vault.initialize_templates()

            password = "local-perception-admin-pass"
            http_settings = HTTPSettings(
                enabled=True,
                admin=HTTPAdminSettings(enabled=True),
                devices=[
                    HTTPDeviceSettings(
                        device_id="esp32-1",
                        device_type="esp32",
                        user_id="local",
                        conversation_id="main",
                        token="esp32-secret-token",
                    ),
                    HTTPDeviceSettings(
                        device_id="phone-1",
                        device_type="mobile",
                        user_id="local",
                        conversation_id="main",
                        token="phone-secret-token",
                    ),
                    HTTPDeviceSettings(
                        device_id="desktop-1",
                        device_type="desktop",
                        user_id="local",
                        conversation_id="main",
                        token="desktop-secret-token",
                    ),
                ],
            )
            transcriber = _StubTranscriber(["今天下午三点记得复盘感知架构。", "   "])
            interface = HTTPInterface(
                http_settings,
                gateway,
                environ={"PURIN_ADMIN_PASSWORD": password},
                audio_settings=AudioPerceptionSettings(
                    enabled=True,
                    storage_path="audio",
                ),
                base_dir=tmp_path,
            )
            interface.audio._transcriber = transcriber

            worker = PerceptionWorker(
                store,
                {"local": vault},
                _StubPerceptionModel(),
                PerceptionAgentSettings(
                    debounce_seconds=0, cooldown_seconds=0, bucket_threshold=100
                ),
                timezone="Asia/Shanghai",
            )

            esp_headers = {
                "X-Device-ID": "esp32-1",
                "Authorization": "Bearer esp32-secret-token",
            }
            desktop_headers = {
                "X-Device-ID": "desktop-1",
                "Authorization": "Bearer desktop-secret-token",
            }

            async with TestClient(TestServer(interface.create_app())) as client:
                # Legacy slice endpoints are completely removed.
                for legacy_route in ("/v1/slices", "/v1/audio/slices", "/v1/image/slices"):
                    async with client.post(legacy_route, headers=esp_headers, json={}) as resp:
                        assert resp.status in (404, 405)

                # 1. Filtered Purin self-activity -> 0 points.
                visit_start = now
                visit_end = advance(20)
                async with client.post(
                    "/v1/perceptions",
                    headers=desktop_headers,
                    json={
                        "event_id": "purin-self-1",
                        "occurred_at": visit_end.isoformat(),
                        "state_key": "desktop.window_span",
                        "value": {
                            "foreground_app": "Purin",
                            "window_title": "Purin",
                            "started_at": visit_start.isoformat(),
                            "ended_at": visit_end.isoformat(),
                            "duration_seconds": 20,
                        },
                    },
                ) as resp:
                    assert resp.status == 202

                # 2. ESP32 reading progress -> routine perception (+2 points).
                read_time = advance(10)
                async with client.post(
                    "/v1/perceptions",
                    headers=esp_headers,
                    json={
                        "event_id": "reading-1",
                        "occurred_at": read_time.isoformat(),
                        "state_key": "reader.progress",
                        "value": {
                            "text": "阅读进度更新：《三体》读到 25%。",
                            "book_id": "three-body",
                            "title": "三体",
                            "format": "txt",
                            "offset_bytes": 2500,
                            "total_bytes": 10000,
                            "at_end": False,
                        },
                    },
                ) as resp:
                    assert resp.status == 202

                # 3. Deep desktop visit (>= 300s) -> +5 points.
                deep_start = advance(5)
                deep_end = advance(360)
                async with client.post(
                    "/v1/perceptions",
                    headers=desktop_headers,
                    json={
                        "event_id": "deep-visit-1",
                        "occurred_at": deep_end.isoformat(),
                        "state_key": "desktop.window_span",
                        "value": {
                            "foreground_app": "Code",
                            "window_title": "perception_worker.py - Purin",
                            "started_at": deep_start.isoformat(),
                            "ended_at": deep_end.isoformat(),
                            "duration_seconds": 360,
                        },
                    },
                ) as resp:
                    assert resp.status == 202

                ran, _ = await worker.process_user("local")
                assert not ran
                state = store.perception_agent.get_state("local")
                assert state.bucket_score == 7  # 2 (reading) + 5 (deep visit)

                # 4. ESP32 audio upload -> transcribed -> +100 urgent points -> triggers bucket!
                advance(5)
                audio_headers = {
                    **esp_headers,
                    "Content-Type": "audio/ogg",
                    "X-Recording-ID": "rec_01",
                    "X-Segment-Sequence": "1",
                    "X-Start-Sample": "0",
                    "X-Sample-Count": "16000",
                    "X-Sample-Rate": "16000",
                    "X-Recording-Elapsed-Samples": "16000",
                }
                for device_id, token in (
                    ("phone-1", "phone-secret-token"), ("desktop-1", "desktop-secret-token")
                ):
                    headers = {**audio_headers, "X-Device-ID": device_id,
                               "Authorization": f"Bearer {token}"}
                    async with client.post(
                        "/v1/perceptions/audio", headers=headers, data=ogg_data
                    ) as resp:
                        assert resp.status == 403
                assert store.next_perception_audio() is None
                async with client.post(
                    "/v1/perceptions/audio", headers=audio_headers, data=ogg_data
                ) as resp:
                    assert resp.status == 202
                    audio_receipt = await resp.json()
                    audio_event_id = audio_receipt["event_id"]

                while store.next_perception_audio() is not None:
                    await interface.audio.process_once()

                async with client.get(
                    f"/v1/perceptions/audio/{audio_event_id}", headers=esp_headers
                ) as resp:
                    assert resp.status == 200
                    status_body = await resp.json()
                    assert status_body["status"] == "ready"
                    assert "复盘感知架构" in status_body["transcript"]

                advance(2)
                ran, _ = await worker.process_user("local")
                assert ran
                assert store.perception_agent.get_state("local").bucket_score == 0

                # 5. Empty audio segment -> filtered with audio_empty, 0 points.
                advance(5)
                empty_audio_headers = {
                    **audio_headers,
                    "X-Segment-Sequence": "2",
                    "X-Start-Sample": "16000",
                    "X-Recording-Elapsed-Samples": "32000",
                }
                async with client.post(
                    "/v1/perceptions/audio", headers=empty_audio_headers, data=ogg_data
                ) as resp:
                    assert resp.status == 202
                    empty_audio_id = (await resp.json())["event_id"]

                while store.next_perception_audio() is not None:
                    await interface.audio.process_once()

                # 6. Offline burst of 15 routine perceptions (30 raw, capped at 25 credited).
                for idx in range(15):
                    t = advance(1)
                    async with client.post(
                        "/v1/perceptions",
                        headers=esp_headers,
                        json={
                            "event_id": f"burst-read-{idx}",
                            "occurred_at": t.isoformat(),
                            "state_key": "reader.progress",
                            "value": {
                                "text": f"阅读进度更新：《三体》第 {idx + 1} 章。",
                                "book_id": "three-body",
                                "title": "三体",
                                "format": "txt",
                                "offset_bytes": 3000 + idx * 100,
                                "total_bytes": 10000,
                                "at_end": False,
                            },
                        },
                    ) as resp:
                        assert resp.status == 202

                ran, _ = await worker.process_user("local")
                assert not ran
                assert store.perception_agent.get_state("local").bucket_score == 25

                # 7. Sign into Admin API and verify view=perception points and trigger node.
                admin_headers = {"X-Forwarded-Proto": "https"}
                origin = str(client.make_url("/").origin().with_scheme("https"))
                async with client.post(
                    "/admin/login",
                    headers={**admin_headers, "Origin": origin},
                    data={"password": password},
                    allow_redirects=False,
                ) as login:
                    assert login.status == 303
                    cookie = login.cookies["__Host-purin-admin"].value
                    admin_headers["Cookie"] = "__Host-purin-admin=" + cookie

                async with client.get(
                    "/admin/records/c-main/history?view=perception&limit=50",
                    headers=admin_headers,
                ) as resp:
                    assert resp.status == 200
                    history_body = await resp.json()
                    items = history_body["items"]

                by_id = {item["id"]: item for item in items}

                # Check capped offline burst items: 12 get +2, 1 gets +1, 2 get +0 (capped).
                burst_items = [
                    item
                    for item in items
                    if item.get("raw", {}).get("producer_event_id", "").startswith("burst-read-")
                ]
                assert len(burst_items) == 15
                assert sum(item["salience"]["points"] for item in burst_items) == 25
                assert any(
                    item["salience"]["capped"] and item["salience"]["points"] == 0
                    for item in burst_items
                )

                # Check empty audio segment -> filtered, 0 points.
                assert by_id[empty_audio_id]["filter_result"] == "filtered"
                assert by_id[empty_audio_id]["salience"]["points"] == 0

                # Trigger marker node sits right above the triggering batch in DESC order.
                trigger_nodes = [item for item in items if item["id"].startswith("perception-run-")]
                assert len(trigger_nodes) == 1
                trigger_node = trigger_nodes[0]
                assert trigger_node["run"]["status"] == "completed"
                assert trigger_node["run"]["trigger"] == {
                    "bucket_score": 107,
                    "threshold": 100,
                    "is_continuation": False,
                }
                member_points = [m["points"] for m in trigger_node["members"]]
                assert sorted(member_points) == [2, 5, 100]

                trigger_idx = items.index(trigger_node)
                audio_idx = items.index(by_id[audio_event_id])
                assert trigger_idx < audio_idx
                assert by_id[audio_event_id]["salience"]["points"] == 100
                assert by_id[audio_event_id]["salience"]["urgent"] is True

                run_id = trigger_node["run"]["id"]
                details_url = f"/admin/records/c-main/history/perception-runs/{run_id}/activities"
                async with client.get(details_url, headers=admin_headers) as resp:
                    assert resp.status == 200 and "no-store" in resp.headers["Cache-Control"]
                    detail = await resp.json()
                    assert not detail["partial"]
                    assert [row["id"] for row in detail["raw"]] == [
                        m["id"] for m in trigger_node["members"] if m["via"] == "batch"
                    ]
                    assert "复盘感知架构" in detail["formatted"]
                    assert "【当前共享黑板" not in detail["formatted"]
                async with client.get(details_url + "?view=all", headers=admin_headers) as resp:
                    assert resp.status == 400

                # Verify audio attachment download works through perception history files.
                audio_files = by_id[audio_event_id]["files"]
                assert len(audio_files) == 1
                async with client.get(
                    f"/admin/records/c-main/history/files/{audio_files[0]['id']}",
                    headers=admin_headers,
                ) as dl:
                    assert dl.status == 200
                    assert await dl.read() == ogg_data

    asyncio.run(scenario())
