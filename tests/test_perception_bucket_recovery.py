import asyncio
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


class _PageModel:
    def __init__(self, fail_on: int | None = None) -> None:
        self.fail_on = fail_on
        self.calls = 0

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        self.calls += 1
        if self.calls == self.fail_on:
            raise RuntimeError("model disconnected")
        yield AssistantMessage("Observed a change in device status.")


@pytest.mark.parametrize("failed_page", [1, 2], ids=["first-page", "continuation"])
def test_restart_finishes_original_bucket(tmp_path: Path, failed_page: int) -> None:
    async def scenario() -> None:
        db = tmp_path / "events.sqlite3"
        now = datetime(2026, 12, 8, 12, tzinfo=UTC)
        vault = MemoryVault(tmp_path / "memory", timezone="UTC")
        vault.initialize()
        vault.initialize_templates()
        settings = PerceptionAgentSettings(
            bucket_threshold=4, debounce_seconds=0, cooldown_seconds=0,
        )

        with SQLiteStore(db, clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="esp", user_id="user"))
            gateway.register_conversation("main", "user")
            device = gateway.perception.connect("esp", conversation_id="main")
            original = []
            for age in (2, 1):
                receipt = await device.observe(
                    "device.state", age, occurred_at=now - timedelta(days=age),
                    producer_event_id=f"original-{age}",
                )
                original.append(receipt.event.event_id)
            worker = PerceptionWorker(
                store, {"user": vault}, _PageModel(failed_page), settings, timezone="UTC",
            )
            with pytest.raises(RuntimeError, match="model disconnected"):
                await worker.process_user("user")
            pending = store.perception_agent.get_state("user")
            assert pending.bucket_score == 4

        with SQLiteStore(db, clock=lambda: now) as store:
            device = EventGateway(store).perception.connect("esp", conversation_id="main")
            await device.observe("device.state", "new", occurred_at=now, producer_event_id="new")
            model = _PageModel()
            raised_threshold = settings.model_copy(update={"bucket_threshold": 100})
            restarted = PerceptionWorker(
                store, {"user": vault}, model, raised_threshold, timezone="UTC",
            )
            worked, _ = await restarted.process_user("user")
            assert worked
            assert model.calls == 3 - failed_page
            assert store.perception_agent.get_state("user").processed_seq == pending.scored_seq

            worked, _ = await restarted.process_user("user")
            assert not worked
            next_bucket = store.perception_agent.get_state("user")
            assert next_bucket.bucket_score == 2
            assert next_bucket.scored_seq > next_bucket.processed_seq

            history, _ = store.history.browse_history(
                user_id="user", conversation_id="main", view="perception",
            )
            runs = [item for item in history if item.run]
            assert len(runs) == 3
            completed = []
            for item in runs:
                assert item.run is not None
                trigger = item.run["trigger"]
                member, = item.members
                assert trigger["threshold"] == trigger["bucket_score"] == 4
                assert trigger["is_continuation"] == (member["id"] == original[1])
                if item.run["status"] == "completed":
                    completed.append(member["id"])
                else:
                    assert item.run["status"] == "failed"
                    assert member["id"] == original[failed_page - 1]
            assert sorted(completed) == sorted(original)

    asyncio.run(scenario())
