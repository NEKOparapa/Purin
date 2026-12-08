import asyncio
from datetime import UTC, datetime

import pytest

from purin.agent import AssistantMessage
from purin.events.core.types import Device
from purin.events.ingress.gateway import EventGateway
from purin.events.storage.history import HistoryItem
from purin.events.storage.sqlite import SQLiteStore


def test_trigger_scope_timestamp_ties_and_cursor() -> None:
    occurred = datetime(2026, 12, 1, 9, tzinfo=UTC)
    started = datetime(2026, 12, 3, 8, tzinfo=UTC)
    with SQLiteStore(clock=lambda: started) as store:
        gateway = EventGateway(store)
        gateway.register_device(Device(device_id="reader", user_id="u"))
        for room in ("batch", "anchor", "unrelated"):
            gateway.register_conversation(room, "u")

        def observe(room: str, text: str) -> str:
            device = gateway.perception.connect("reader", conversation_id=room)
            receipt = asyncio.run(device.observe("reader.progress", {"text": text},
                                                 occurred_at=occurred))
            return receipt.event.event_id

        batch_event = observe("batch", "batch")
        source = observe("anchor", "page 2")
        next_event = observe("anchor", "page 3")
        # The first page of the batch belongs to another room than the crossing event.
        with pytest.raises(RuntimeError, match="before model"):
            with store.perception_agent.track_page(
                "u", after_seq=0, through_seq=1, bucket_score=6, threshold=4, anchor_seq=2,
            ):
                raise RuntimeError("before model")
        with store.perception_agent.track_page(
            "u", after_seq=1, through_seq=3, bucket_score=6, threshold=4, is_continuation=True,
        ):
            pass
        unrelated = observe("unrelated", "after the old attempt")
        assert store.history.latest_perception_trigger("u") == 2

        def history(room: str, limit: int) -> list[HistoryItem]:
            cursor = None
            items = []
            while True:
                page, cursor = store.history.browse_history(
                    user_id="u", conversation_id=room, view="perception",
                    limit=limit, cursor=cursor,
                )
                assert page
                items.extend(page)
                if cursor is None:
                    return items

        for size in (1, 2, 50):
            items = history("anchor", size)
            assert [row.id for row in items] == ["perception-run-2", next_event,
                                                 "perception-run-1", source]
            assert items[2].occurred_at == items[3].occurred_at
            assert items[2].run["started_at"] == items[0].occurred_at
            assert items[0].run["trigger"]["is_continuation"]
        batch = history("batch", 1)
        assert [row.id for row in batch] == ["perception-run-1", batch_event]
        assert batch[0].occurred_at == batch[0].run["started_at"]
        assert [row.id for row in history("unrelated", 1)] == [unrelated]


def test_selected_old_run_paginates_only_its_transcript() -> None:
    with SQLiteStore() as store:
        store.register_conversation("room", "u")
        store.register_conversation("other-room", "other")
        with store.agent_runs.track("u", "perception", "activity") as run:
            for text in ("one", "two", "three"):
                run.append(AssistantMessage(text=text))
        for _ in range(45):
            with store.agent_runs.track("u", "perception", "activity"):
                pass
        options = dict(user_id="u", conversation_id="room", view="perceptionagent")
        page, cursor = store.history.browse_history(**options, run_id=1, limit=2)
        assert [item.text for item in page] == ["three", "two"]
        assert cursor is not None
        page, cursor = store.history.browse_history(**options, run_id=1, limit=2, cursor=cursor)
        assert [item.text for item in page] == ["one"]
        assert cursor is None
        with pytest.raises(LookupError):
            store.history.browse_history(user_id="other", conversation_id="other-room",
                                        view="perceptionagent", run_id=1)
        with pytest.raises(ValueError):
            store.history.browse_history(**options, run_id=1, cursor="perceptionagent:2:4:0")
