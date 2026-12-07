import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from purin.agent import AgentContext, AgentRunner, AssistantMessage
from purin.config.models import MemorySettings
from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.runtime.scheduler import RunScheduler
from purin.events.storage.repositories.records import RecordBatchInput, RecordInput
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


async def _submit(gateway: EventGateway, device: str, at: datetime, text: str) -> str:
    batch = await gateway.record.connect(device).submit(RecordBatchInput(
        record_type="document", items=[RecordInput(occurred_at=at, content=text)],
    ))
    return batch.batch_id


async def _wait_for_plan(store: SQLiteStore, user: str, next_run: datetime) -> None:
    # Watch the durable plan while the model is blocked; this write has no public event.
    while store.memory.schedule(user).next_run_at != next_run:  # noqa: ASYNC110
        await asyncio.sleep(0.01)


@pytest.mark.parametrize(
    ("overlaps", "fail_first"),
    [(True, False), (True, True), (False, False)],
    ids=["at-deadline", "failed-at-deadline", "before-deadline"],
)
def test_recovered_record_only_skips_a_plan_if_still_running_at_deadline(
    tmp_path: Path, overlaps: bool, fail_first: bool,
) -> None:
    async def exercise() -> None:
        now = datetime(2026, 12, 1, 2, 59, 59, 900_000, tzinfo=UTC)
        database = tmp_path / "events.sqlite"
        with SQLiteStore(database, clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="phone", user_id="owner"))
            gateway.register_conversation("room", "owner")
            plan = store.memory.set_schedule("owner", interval_days=2, local_time="03:00",
                                             timezone="UTC")
            await gateway.conversation.connect("phone", "room").send("dialogue to review later")
            batch_id = await _submit(gateway, "phone", now, "new document")

        channels: list[str] = []
        reading, finish = asyncio.Event(), asyncio.Event()

        class Model:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                channel = context.system_prompt.split("来源：", 1)[1].splitlines()[0]
                channels.append(channel)
                if channel == "record:document":
                    reading.set()
                    await finish.wait()
                    if fail_first and channels.count(channel) == 1:
                        raise RuntimeError("record model interrupted")
                yield AssistantMessage("done")

        # No gateway signal survives this restart. Only the persisted pending record remains.
        with SQLiteStore(database, clock=lambda: now) as store:
            vault = MemoryVault(tmp_path / "vault")
            vault.initialize()
            worker = MemoryWorker(
                store, {"owner": vault}, Model(), MemorySettings(poll_interval=0.01),
                timezone="UTC",
            )
            upcoming = plan.next_run_at + timedelta(days=2) if overlaps else plan.next_run_at
            async with asyncio.timeout(3):
                active = asyncio.create_task(worker.process_user("owner"))
                await reading.wait()
                if overlaps:
                    now = plan.next_run_at
                    await _wait_for_plan(store, "owner", upcoming)
                    assert not active.done()
                finish.set()
                if fail_first:
                    with pytest.raises(RuntimeError, match="record model interrupted"):
                        await active
                    assert await worker.process_user("owner")
                else:
                    assert await active
                assert not await worker.process_user("owner")
            assert store.records.get("owner", batch_id).processed_items == 1
            expected = ["record:document"] * (2 if fail_first else 1)
            assert channels == expected
            assert store.memory.profile_status("owner").cursor == 0
            assert store.memory.schedule("owner").next_run_at == upcoming
            now = upcoming
            async with asyncio.timeout(3):
                while await worker.process_user("owner"):
                    pass
            assert channels == [*expected, "conversation", "maintenance"]
            assert store.memory.schedule("owner").next_run_at == upcoming + timedelta(days=2)

    asyncio.run(exercise())


def test_changed_plan_skips_occurrence_during_active_scheduled_maintenance(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        now = datetime(2026, 12, 1, 3, tzinfo=UTC)
        started, release = asyncio.Event(), asyncio.Event()
        calls = 0

        class Model:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                nonlocal calls
                assert "来源：maintenance" in context.system_prompt
                calls += 1
                started.set()
                await release.wait()
                yield AssistantMessage("done")

        with SQLiteStore(clock=lambda: now) as store:
            vault = MemoryVault(tmp_path / "vault")
            vault.initialize()
            store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
            worker = MemoryWorker(
                store, {"owner": vault}, Model(), MemorySettings(poll_interval=3600),
                timezone="UTC",
            )
            async with asyncio.timeout(3):
                active = asyncio.create_task(worker.process_user("owner"))
                try:
                    await started.wait()
                    changed = store.memory.set_schedule(
                        "owner", interval_days=3, local_time="03:02",
                    )
                    now = changed.next_run_at
                    worker.wakeup("owner")
                    upcoming = now + timedelta(days=3)
                    await _wait_for_plan(store, "owner", upcoming)
                    assert not active.done()
                finally:
                    release.set()
                    await active
            assert calls == 1 and not await worker.process_user("owner")
            assert store.memory.schedule("owner").next_run_at == upcoming
            now = upcoming
            assert await worker.process_user("owner")
            assert calls == 2
            assert store.memory.schedule("owner").next_run_at == upcoming + timedelta(days=3)

    asyncio.run(exercise())


@pytest.mark.parametrize("overlaps", [False, True])
def test_late_clock_check_only_skips_time_spent_processing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, overlaps: bool,
) -> None:
    async def exercise() -> None:
        due = datetime(2026, 12, 1, 3, tzinfo=UTC)
        now = due - timedelta(minutes=1)

        class Model:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                nonlocal now
                now = due if overlaps else due - timedelta(seconds=1)
                yield AssistantMessage("done")

        async def delayed_check(user: str, work: asyncio.Task[float], delay: float) -> None:
            nonlocal now
            await work
            # Simulate the scheduler resuming much later than the actual end of this record.
            now = due + timedelta(days=3)

        with SQLiteStore(clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="phone", user_id="owner"))
            store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
            await _submit(gateway, "phone", now, "document with an early deadline")
            vault = MemoryVault(tmp_path / "vault")
            vault.initialize()
            worker = MemoryWorker(
                store, {"owner": vault}, Model(), MemorySettings(), timezone="UTC",
            )
            monkeypatch.setattr(worker._loop, "wait_for_work_or_wakeup", delayed_check)
            assert await worker.process_user("owner")
            expected = due + timedelta(days=1) if overlaps else due
            assert store.memory.schedule("owner").next_run_at == expected

    asyncio.run(exercise())


def test_record_arriving_during_maintenance_is_drained_and_other_account_runs(
    tmp_path: Path,
) -> None:
    async def exercise() -> None:
        now = datetime(2026, 12, 1, 3, tzinfo=UTC)
        maintenance, release = asyncio.Event(), asyncio.Event()
        reading = {user: asyncio.Event() for user in ("alpha", "beta")}
        calls: list[str] = []

        class Model:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                if "来源：maintenance" in context.system_prompt:
                    calls.append("maintenance")
                    maintenance.set()
                    await release.wait()
                else:
                    evidence = "\n".join(message.text for message in context.messages)
                    user = next(user for user in reading if f"{user}'s document" in evidence)
                    calls.append(user)
                    reading[user].set()
                yield AssistantMessage("done")

        with SQLiteStore(clock=lambda: now) as store:
            gateway = EventGateway(store)
            vaults = {user: MemoryVault(tmp_path / user) for user in ("alpha", "beta")}
            for user, vault in vaults.items():
                vault.initialize()
                gateway.register_device(Device(device_id=user, user_id=user))
                store.memory.set_schedule(user, local_time="03:00" if user == "alpha" else "04:00",
                                          timezone="UTC")
            model = Model()
            worker = MemoryWorker(store, vaults, model, MemorySettings(poll_interval=3600),
                                  timezone="UTC")
            async with asyncio.timeout(4), RunScheduler(
                gateway, lambda _: AgentRunner(model), memory_worker=worker,
            ):
                await maintenance.wait()
                alpha = await _submit(gateway, "alpha", now, "alpha's document")
                beta = await _submit(gateway, "beta", now, "beta's document")
                await reading["beta"].wait()
                assert not await worker.process_user("beta")
                assert store.records.get("beta", beta).processed_items == 1
                assert calls == ["maintenance", "beta"]
                assert store.records.get("alpha", alpha).processed_items == 0
                release.set()
                await reading["alpha"].wait()
                assert not await worker.process_user("alpha")
                assert store.records.get("alpha", alpha).processed_items == 1
            assert calls == ["maintenance", "beta", "alpha"]
            assert store.memory.schedule("alpha").next_run_at == now + timedelta(days=1)

    asyncio.run(exercise())
