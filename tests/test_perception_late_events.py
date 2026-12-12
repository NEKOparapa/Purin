import asyncio
import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from purin.agent import AgentContext, AssistantMessage, ModelEvent
from purin.config.models import PerceptionAgentSettings
from purin.events.core import Device
from purin.events.ingress import EventGateway
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


class _Model:
    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        yield AssistantMessage("Observed the device state.")


@pytest.mark.parametrize("continuation", [False, True], ids=["anchored-run", "continuation"])
def test_late_perceptions_stay_in_history(tmp_path: Path, continuation: bool) -> None:
    async def scenario() -> None:
        now = datetime(2026, 12, 8, 12, 0, 0, 654321, tzinfo=UTC)
        anchor = now - timedelta(hours=1)
        cutoff = now if continuation else anchor
        before = cutoff - timedelta(microseconds=1)
        db = tmp_path / "events.sqlite3"
        vault = MemoryVault(tmp_path / "memory", timezone="UTC")
        vault.initialize()
        vault.initialize_templates()
        settings = PerceptionAgentSettings(
            bucket_threshold=4,
            debounce_seconds=0,
            cooldown_seconds=0,
        )

        with SQLiteStore(db, clock=lambda: now) as store:
            gateway = EventGateway(store)
            for name in ("origin", "reader", "phone", "desktop"):
                gateway.register_device(Device(device_id=name, user_id="user"))
            gateway.register_conversation("main", "user")
            gateway.register_conversation("capture", "user")
            source = gateway.perception.connect("origin", conversation_id="main")
            # Only the 121st activity starts a continuation with its own time cutoff.
            for age in range(120 if continuation else 1, 0, -1):
                await source.observe(
                    "device.state", age, occurred_at=anchor - timedelta(seconds=age),
                )
            await source.observe("device.state", "second", occurred_at=anchor)
            worker = PerceptionWorker(store, {"user": vault}, _Model(), settings, timezone="UTC")
            worked, _ = await worker.process_user("user")
            assert worked

        with SQLiteStore(db, clock=lambda: now + timedelta(minutes=5)) as store:
            gateway = EventGateway(store)
            reader = gateway.perception.connect("reader", conversation_id="capture")
            phone = gateway.perception.connect("phone", conversation_id="capture")
            desktop = gateway.perception.connect("desktop", conversation_id="capture")
            wakeups = []
            gateway.subscribe_wakeups(lambda layer, user: wakeups.append((layer, user)))
            book = {"book_id": "A", "format": "txt", "text": "Read page 3", "offset_bytes": 30}
            late_receipts = [
                await reader.observe(
                    "reader.progress", book, occurred_at=before, producer_event_id="late-book"
                ),
                await phone.observe(
                    "mobile.location",
                    {
                        "latitude": 30.0,
                        "longitude": 120.0,
                        "accuracy_m": 5.0,
                        "coordinate_system": "wgs84",
                        "kind": "fix",
                    },
                    occurred_at=before,
                ),
                await reader.observe_audio(
                    {
                        "file": "a" * 64 + ".ogg",
                        "sha256": "a" * 64,
                        "bytes": 32,
                        "recording_id": "sample",
                        "sequence": 1,
                        "start_sample": 0,
                        "samples": 16000,
                    },
                    occurred_at=before,
                ),
            ]
            start = before - timedelta(minutes=10)
            for device, key in ((phone, "mobile.app_usage"), (desktop, "desktop.window_span")):
                visit_fields = (
                    {"device_platform": "android", "activity_id": "visit"}
                    if device is phone else {"window_title": "Draft"}
                )
                late_receipts.append(
                    await device.publish(
                        "state.observed",
                        {
                            "subject": f"device:{device.device_id}",
                            "state_key": key,
                            "value": {
                                "foreground_app": "Editor",
                                **visit_fields,
                                "started_at": start.isoformat(),
                                "ended_at": before.isoformat(),
                                "duration_seconds": 600,
                                "visual_observations": [],
                            },
                            "image_recognition": "pending",
                            "frames": [{"occurred_at": before.isoformat(), "sha256": "c" * 64}],
                        },
                        correlation_id="desktop-window:" + "b" * 64,
                        occurred_at=before,
                    )
                )
            replay = await reader.observe(
                "reader.progress", book, occurred_at=before, producer_event_id="late-book"
            )
            assert replay.duplicate and replay.event.event_id == late_receipts[0].event.event_id
            assert not wakeups
            assert store.next_perception_audio() is None
            assert store.next_mobile_location() is None
            assert store.desktop.next_desktop_frame() is None
            assert not store.list_states(user_id="user", conversation_id="capture")
            page, _ = store.history.browse_history(
                user_id="user",
                conversation_id="capture",
                view="perception",
            )
            assert {item.id for item in page} == {r.event.event_id for r in late_receipts}
            for item in page:
                assert item.filter_result == "filtered"
                assert item.salience and item.salience["credited_points"] == 0
                assert item.raw and item.raw.occurred_at == before
                if item.raw.payload["state_key"] == "audio.recording":
                    status = store.perception_audio_status(item.id)
                    assert status["status"] == "filtered" and status["transcript"] is None
                if item.raw.payload.get("frames"):
                    assert item.raw.payload["image_recognition"] == "filtered"
                stages = store.history.perception_stages("user", "capture", item.id)
                assert stages["filter_reason"] == "before_perception_trigger"
                assert stages["parts"] == []

            equal = await reader.observe("reader.progress", book, occurred_at=cutoff)
            later = await phone.observe(
                "device.state",
                "active",
                occurred_at=cutoff + timedelta(microseconds=1),
            )
            assert equal.perception_changed and later.perception_changed
            assert wakeups == [("perception", "user")] * 2
            worker = PerceptionWorker(store, {"user": vault}, _Model(), settings, timezone="UTC")
            worked, _ = await worker.process_user("user")
            assert worked
            page, _ = store.history.browse_history(
                user_id="user",
                conversation_id="capture",
                view="perception",
            )
            (run,) = [item for item in page if item.run]
            assert {m["id"] for m in run.members} == {equal.event.event_id, later.event.event_id}
            assert run.run and run.run["trigger"]["bucket_score"] == 4

            gateway.register_device(Device(device_id="other-reader", user_id="other"))
            other = gateway.perception.connect("other-reader")
            receipt = await other.observe("reader.progress", book, occurred_at=before)
            assert receipt.perception_changed
            assert (await store.perception_agent.refresh_bucket("other")).bucket_score == 2

    asyncio.run(scenario())


def test_running_marker_and_v55_upgrade_use_original_visit_time(tmp_path: Path) -> None:
    db = tmp_path / "events.sqlite3"
    end = datetime(2026, 12, 8, 10, 0, 0, 1, tzinfo=UTC)
    frame = end - timedelta(seconds=10)
    now = end + timedelta(hours=1)
    with SQLiteStore(db, clock=lambda: now) as store:
        gateway = EventGateway(store)
        gateway.register_device(Device(device_id="desktop", user_id="u"))
        endpoint = gateway.perception.connect("desktop")
        visit = asyncio.run(endpoint.publish(
            "state.observed",
            {
                "subject": "device:desktop",
                "state_key": "desktop.window_span",
                "value": {
                    "foreground_app": "Editor", "duration_seconds": 60,
                    "started_at": (end - timedelta(minutes=1)).isoformat(),
                    "ended_at": end.isoformat(), "visual_observations": [],
                },
                "frames": [{"occurred_at": frame.isoformat()}],
                "image_recognition": "pending",
            },
            occurred_at=end, correlation_id="desktop-window:" + "a" * 64,
        ))
        assert store.desktop.record_desktop_frame(visit.event.event_id, 0, "Editing a document")
        repo = store.perception_agent
        state = asyncio.run(repo.refresh_bucket("u", threshold=7))
        anchor = repo.threshold_anchor(state, 7)
        assert anchor == state.scored_seq
        with pytest.raises(RuntimeError, match="model disconnected"):
            with repo.track_page("u", after_seq=0, through_seq=state.scored_seq,
                                 threshold=7, bucket_score=7, anchor_seq=anchor):
                # The screenshot was taken earlier, but the marker sits at visit completion.
                assert repo.before_trigger("u", end - timedelta(microseconds=1))
                assert not repo.before_trigger("u", end)
                raise RuntimeError("model disconnected")

    # Version 55 already stored all trigger snapshots, even for failed attempts.
    with sqlite3.connect(db) as old:
        old.execute("ALTER TABLE perception_agent_state DROP COLUMN trigger_cutoff_utc")
        old.execute("PRAGMA user_version=55")
    old.close()
    with SQLiteStore(db, clock=lambda: now) as upgraded:
        repo = upgraded.perception_agent
        assert repo.get_state("u").active_threshold == 7
        assert repo.before_trigger("u", end - timedelta(microseconds=1))
        assert not repo.before_trigger("u", end)
        assert not repo.before_trigger("another-user", frame)
