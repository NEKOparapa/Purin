import asyncio
from datetime import UTC, datetime, timedelta

from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.storage.sqlite import SQLiteStore


def test_filtered_desktop_visit_and_late_visual_credit() -> None:
    async def check() -> None:
        start = datetime(2026, 12, 8, 10, tzinfo=UTC)
        end = start + timedelta(seconds=302)
        with SQLiteStore(clock=lambda: end) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="desktop", user_id="user"))
            gateway.register_conversation("room", "user")
            endpoint = gateway.perception.connect("desktop", conversation_id="room")
            receipt = await endpoint.publish(
                "state.observed",
                {
                    "subject": "device:desktop",
                    "state_key": "desktop.window_span",
                    "value": {
                        "foreground_app": "Code",
                        "duration_seconds": 302,
                        "started_at": start.isoformat(),
                        "ended_at": end.isoformat(),
                        "work_objects": [
                            {"occurred_at": start.isoformat(), "window_title": "Short visit"},
                            {
                                "occurred_at": (start + timedelta(seconds=7)).isoformat(),
                                "window_title": "Editor",
                            },
                        ],
                        "input_segments": [{"occurred_at": end.isoformat(), "text": "x" * 501}],
                        "visual_observations": [],
                    },
                    "image_recognition": "pending",
                    "frames": [{"occurred_at": end.isoformat()}],
                },
                correlation_id="desktop-window:" + "0" * 64,
                occurred_at=end,
            )
            event_id = receipt.event.event_id

            def score():
                items, _ = store.history.browse_history(
                    user_id="user", conversation_id="room", view="perception"
                )
                assert items[0].salience is not None
                return items[0].salience

            def stage_points():
                details = store.history.perception_stages("user", "room", event_id)
                return {part["kind"]: part["points"] for part in details["parts"]}

            # Both the rejected input and the seven-second title must be excluded.
            assert (score()["status"], score()["points"], score()["raw_points"]) == (
                "pending", 0, 2,
            )
            assert stage_points() == {"observation": None}
            state = await store.perception_agent.refresh_bucket("user")
            assert state.bucket_score == 2
            assert (score()["status"], score()["points"]) == ("pending", 2)

            assert store.desktop.record_desktop_frame(event_id, 0, "Editing a document")
            assert stage_points() == {"observation": 2, "visual": None}
            assert (score()["points"], score()["raw_points"], score()["visual_points"]) == (2, 7, 0)
            state = await store.perception_agent.refresh_bucket("user", routine_batch_cap=3)
            assert state.bucket_score == 5
            assert stage_points() == {"observation": 2, "visual": 3}
            assert (score()["status"], score()["points"], score()["visual_points"]) == (
                "scored", 5, 3,
            )
            assert score()["batch_caps"] == [3]

    asyncio.run(check())
