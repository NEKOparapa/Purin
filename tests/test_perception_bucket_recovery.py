import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from purin.agent import AgentContext, AssistantMessage, ModelEvent, UserMessage
from purin.config.models import PerceptionAgentSettings
from purin.events.core import Device
from purin.events.ingress import EventGateway
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


class _PageModel:
    def __init__(self, fail_on: int | None = None) -> None:
        self.fail_on = fail_on
        self.prompts: list[str] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        message = context.messages[-1]
        assert isinstance(message, UserMessage)
        self.prompts.append(message.text)
        if len(self.prompts) == self.fail_on:
            raise RuntimeError("model disconnected")
        yield AssistantMessage("Observed a change in device status.")


def test_interleaved_local_dates_share_one_chronological_batch(tmp_path: Path) -> None:
    async def scenario() -> None:
        # Two streams arrive in receipt order 12 → 13 → 12 → 13 in Shanghai.
        # The last receipt is not the latest observation.
        midnight = datetime(2026, 12, 12, 16, tzinfo=UTC)
        zone = "Asia/Shanghai"
        vault = MemoryVault(tmp_path / "memory", timezone=zone)
        vault.initialize()
        vault.initialize_templates()
        with SQLiteStore(clock=lambda: midnight + timedelta(hours=2)) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="esp", user_id="user"))
            gateway.register_conversation("main", "user")
            device = gateway.perception.connect("esp", conversation_id="main")
            ids = []
            for index, minutes in enumerate((-10, 10, -5, 5)):
                receipt = await device.observe(
                    f"sensor.{index // 2}", index,
                    occurred_at=midnight + timedelta(minutes=minutes),
                )
                ids.append(receipt.event.event_id)

            model = _PageModel()
            worker = PerceptionWorker(
                store, {"user": vault}, model,
                PerceptionAgentSettings(bucket_threshold=8, debounce_seconds=0), timezone=zone,
            )
            worked, _ = await worker.process_user("user")
            assert worked
            worked, _ = await worker.process_user("user")
            assert not worked
            (prompt,) = model.prompts
            assert "12月12日 23:50–12月13日 00:10（北京时间）｜4 条活动" in prompt
            daily = vault.read_text("note/daily/2026-12-13.md")
            assert "（活动日期 2026-12-12 至 2026-12-13）" in daily
            history, _ = store.history.browse_history(
                user_id="user", conversation_id="main", view="perception",
            )
            (run,) = [item for item in history if item.run]
            assert run.run and not run.run["trigger"]["is_continuation"]
            assert [m["id"] for m in run.members] == [ids[0], ids[2], ids[3], ids[1]]
            assert "\n".join(m["text"] for m in run.members) in prompt
            state = store.perception_agent.get_state("user")
            assert state.bucket_start_seq == state.processed_seq == state.scored_seq == 4
            assert state.active_threshold is None and state.bucket_score == 0

    asyncio.run(scenario())


@pytest.mark.parametrize("failed_page", [1, 2], ids=["first-page", "continuation"])
def test_restart_finishes_original_bucket(tmp_path: Path, failed_page: int) -> None:
    async def scenario() -> None:
        db = tmp_path / "events.sqlite3"
        now = datetime(2026, 12, 8, 12, tzinfo=UTC)
        vault = MemoryVault(tmp_path / "memory", timezone="UTC")
        vault.initialize()
        vault.initialize_templates()
        # Fill the 120-item page and put the trigger on the one-item continuation.
        count = 121
        threshold = 2 * count
        settings = PerceptionAgentSettings(
            bucket_threshold=threshold, routine_batch_cap=threshold,
            debounce_seconds=0, cooldown_seconds=0,
        )

        with SQLiteStore(db, clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="esp", user_id="user"))
            gateway.register_conversation("main", "user")
            device = gateway.perception.connect("esp", conversation_id="main")
            original = []
            for age in range(count, 0, -1):
                receipt = await device.observe(
                    "device.state", age, occurred_at=now - timedelta(seconds=age),
                    producer_event_id=f"original-{age}",
                )
                original.append(receipt.event.event_id)
            worker = PerceptionWorker(
                store, {"user": vault}, _PageModel(failed_page), settings, timezone="UTC",
            )
            with pytest.raises(RuntimeError, match="model disconnected"):
                await worker.process_user("user")
            pending = store.perception_agent.get_state("user")
            assert pending.bucket_score == threshold
            assert pending.processed_seq == (0 if failed_page == 1 else 120)

        with SQLiteStore(db, clock=lambda: now) as store:
            device = EventGateway(store).perception.connect("esp", conversation_id="main")
            await device.observe("device.state", "new", occurred_at=now, producer_event_id="new")
            model = _PageModel()
            raised_threshold = settings.model_copy(update={"bucket_threshold": threshold + 1})
            restarted = PerceptionWorker(
                store, {"user": vault}, model, raised_threshold, timezone="UTC",
            )
            worked, _ = await restarted.process_user("user")
            assert worked
            assert len(model.prompts) == 3 - failed_page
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
            pages = [original[:120], original[120:]]
            completed = []
            for item in runs:
                assert item.run is not None
                trigger = item.run["trigger"]
                members = [m["id"] for m in item.members]
                assert trigger["threshold"] == trigger["bucket_score"] == threshold
                assert members == pages[int(trigger["is_continuation"])]
                if item.run["status"] == "completed":
                    completed.extend(members)
                else:
                    assert item.run["status"] == "failed"
                    assert members == pages[failed_page - 1]
            assert sorted(completed) == sorted(original)

    asyncio.run(scenario())
