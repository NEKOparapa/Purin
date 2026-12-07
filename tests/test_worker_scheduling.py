import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from purin.agent import AgentContext, AgentRunner, AssistantMessage
from purin.config.models import HTTPSettings, MemorySettings, PerceptionAgentSettings
from purin.events.core.types import Device, SchedulerBusyError
from purin.events.ingress import EventGateway
from purin.events.runtime.account_worker import AccountWorkerLoop
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.runtime.scheduler import RunScheduler
from purin.events.slices.image import ScreenshotObservation
from purin.events.slices.processor import SliceProcessor
from purin.events.storage.repositories.memory import MemorySchedule
from purin.events.storage.repositories.records import RecordBatchInput, RecordInput
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface
from purin.memory import MemoryVault


def test_account_plan_error_does_not_stop_other_memory_accounts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def exercise() -> None:
        failed_plan = asyncio.Event()
        completed = asyncio.Event()
        now = datetime(2026, 12, 1, tzinfo=UTC)

        class Model:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                completed.set()
                yield AssistantMessage("done")

        with SQLiteStore(clock=lambda: now) as store:
            vaults = {name: MemoryVault(tmp_path / name) for name in ("alpha", "beta")}
            for name, vault in vaults.items():
                vault.initialize()
                store.memory.set_schedule(name, local_time="03:00", timezone="UTC")
            store.sessions.acquire_scheduler("test", lease_seconds=86400)
            schedule = store.memory.schedule
            reads = 0

            def read_schedule(user: str) -> MemorySchedule:
                nonlocal reads
                if user == "alpha":
                    reads += 1
                    if reads == 2:
                        failed_plan.set()
                        raise OSError("unavailable account plan")
                return schedule(user)

            monkeypatch.setattr(store.memory, "schedule", read_schedule)
            worker = MemoryWorker(
                store, vaults, Model(), MemorySettings(poll_interval=0.01), timezone="UTC"
            )
            task = asyncio.create_task(worker.run("test"))
            try:
                async with asyncio.timeout(2):
                    await failed_plan.wait()
                    now += timedelta(hours=3)
                    await completed.wait()
                    assert not task.done()
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(exercise())


@pytest.mark.parametrize("users", [("alpha",), ("alpha", "beta")])
def test_cancelled_child_is_retried_by_its_account(
    users: tuple[str, ...], monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def exercise() -> None:
        completed = {user: asyncio.Event() for user in users}
        alpha_steps = 0

        async def step(user: str) -> float:
            nonlocal alpha_steps
            if user == "alpha":
                alpha_steps += 1
                if alpha_steps == 1:
                    child = asyncio.create_task(asyncio.sleep(60))
                    child.cancel()
                    await child
            completed[user].set()
            return 60

        monkeypatch.setattr("purin.events.runtime.account_worker._INITIAL_BACKOFF", 0.01)
        worker = AccountWorkerLoop(users, "memory", max_backoff=60)
        task = asyncio.create_task(worker.run(step))
        try:
            async with asyncio.timeout(2):
                await asyncio.gather(*(event.wait() for event in completed.values()))
                assert alpha_steps == 2
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert task.cancelled()

    asyncio.run(exercise())


def test_ingress_wakes_only_the_matching_worker_and_account(tmp_path: Path) -> None:
    async def exercise() -> None:
        now = datetime(2026, 12, 1, tzinfo=UTC)
        memory_ran = asyncio.Event()

        class Model:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                if "来源：maintenance" in context.system_prompt:
                    memory_ran.set()
                yield AssistantMessage("done")

        with SQLiteStore(clock=lambda: now) as store:
            gateway = EventGateway(store)
            vaults = {name: MemoryVault(tmp_path / name) for name in ("alpha", "beta")}
            for user, vault in vaults.items():
                vault.initialize()
                gateway.register_device(Device(device_id=user, user_id=user))
                gateway.register_conversation(user, user)
                store.memory.set_schedule(user, local_time="03:00", timezone="UTC")
            model = Model()
            memory = MemoryWorker(
                store, vaults, model, MemorySettings(poll_interval=3600), timezone="UTC",
            )
            perception = PerceptionWorker(
                store, vaults, model, PerceptionAgentSettings(poll_interval=3600), timezone="UTC",
            )
            # Record explicit wakeups; both workers still use their production account loops.
            memory.wakeup = Mock(wraps=memory.wakeup)
            perception.wakeup = Mock(wraps=perception.wakeup)
            async with asyncio.timeout(3), RunScheduler(
                gateway, lambda _: AgentRunner(model), memory_worker=memory,
                perception_worker=perception,
            ) as scheduler:
                chat = await gateway.conversation.connect("alpha", "alpha").send("hello")
                assert chat.job_id and (await scheduler.wait(chat.job_id)).status == "completed"
                signalled_in_transaction = []
                signals = Mock(side_effect=lambda *_: signalled_in_transaction.append(
                    store._connection.in_transaction
                ))
                gateway.subscribe_wakeups(signals)
                records = gateway.record.connect("alpha")
                batch = RecordBatchInput(
                    batch_id="first", record_type="document",
                    items=[RecordInput(occurred_at=now, content="sample")],
                )
                accepted = await records.submit(batch)
                assert accepted.accepted_items == 1
                # The worker can advance processing while a retry is being prepared.
                retry = await records.submit(batch)
                assert retry.batch_id == accepted.batch_id
                assert retry == store.records.get("alpha", accepted.batch_id)
                duplicate = await records.submit(batch.model_copy(update={"batch_id": "repeat"}))
                assert duplicate.deduplicated_items == 1
                signals.assert_called_once_with("record", "alpha")
                assert signalled_in_transaction == [False]
                memory.wakeup.assert_called_once_with("alpha")
                memory.wakeup.reset_mock()
                perception.wakeup.assert_not_called()

                device = gateway.perception.connect("beta")
                for event_id in ("same", "same", "same-state"):
                    await device.observe("activity", "reading", producer_event_id=event_id,
                                         occurred_at=now)
                perception.wakeup.assert_called_once_with("beta")
                perception.wakeup.reset_mock()
                await gateway.slice.connect("alpha").record("slice", occurred_at=now)
                await scheduler.wait_for_slices()
                signals.assert_called_with("perception", "alpha")
                perception.wakeup.assert_called_once_with("alpha")
                memory.wakeup.assert_not_called()

                store.memory.set_schedule("beta", local_time="00:00", timezone="UTC")
                gateway.wakeup("memory_schedule", "beta")
                await memory_ran.wait()
                memory.wakeup.assert_called_once_with("beta")

    asyncio.run(exercise())


def test_delayed_location_wakes_perception_when_address_is_projected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def exercise() -> None:
        projected = asyncio.Event()
        monkeypatch.setattr(
            "purin.interfaces.photon.resolve_location", AsyncMock(return_value="家"),
        )
        with SQLiteStore() as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="phone", user_id="owner"))
            gateway.register_conversation("home", "owner")
            interface = HTTPInterface(HTTPSettings(), gateway, base_dir=tmp_path)
            wakes = Mock(side_effect=lambda source, user_id: projected.set())
            gateway.subscribe_wakeups(wakes)
            await gateway.perception.connect("phone").observe("mobile.location", {
                "kind": "fix", "latitude": 31, "longitude": 121,
                "coordinate_system": "wgs84", "accuracy_m": 20,
            })
            wakes.assert_not_called()
            task = asyncio.create_task(interface.geocoder.run(Mock()))
            try:
                async with asyncio.timeout(2):
                    await projected.wait()
                wakes.assert_called_once_with("perception", "owner")
                assert len(store.timeline.list_activity(user_id="owner")) == 1
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(exercise())


def test_cancelled_screenshot_retries_without_stopping_other_accounts(tmp_path: Path) -> None:
    async def exercise() -> None:
        now = datetime(2026, 12, 1, tzinfo=UTC)
        attempted = asyncio.Event()

        async def observe(*args: object) -> ScreenshotObservation:
            if not attempted.is_set():
                attempted.set()
                child = asyncio.create_task(asyncio.sleep(60))
                child.cancel()
                await child
            return ScreenshotObservation("app", (), (), True, False)

        class Model:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                yield AssistantMessage("ok")

        with SQLiteStore(clock=lambda: now) as store:
            gateway = EventGateway(store)
            for user in ("alpha", "beta"):
                gateway.register_device(Device(device_id=user, user_id=user))
                gateway.register_conversation(user, user)
            vault = MemoryVault(tmp_path / "alpha")
            vault.initialize()
            perception = PerceptionWorker(
                store, {"alpha": vault}, Model(), PerceptionAgentSettings(), timezone="UTC",
            )
            perception.wakeup = Mock(wraps=perception.wakeup)
            image_processor = Mock(observe=observe)
            processor = SliceProcessor(store, image_processor=image_processor, retry_delay=1)
            async with asyncio.timeout(3), RunScheduler(
                gateway, lambda _: AgentRunner(Model()), slice_processor=processor,
                perception_worker=perception, poll_interval=0.01,
            ) as scheduler:
                capture = await gateway.slice.connect("alpha").publish("slice.image", {
                    "sha256": "a" * 64, "capture": {"platform": "ios"},
                })
                await attempted.wait()
                chat = await gateway.conversation.connect("beta", "beta").send("hello")
                assert chat.job_id and (await scheduler.wait(chat.job_id)).status == "completed"
                status = store.slices.get_slice_status(capture.event.event_id)
                assert status.status == "retrying" and status.attempts == 1
                now += timedelta(seconds=2)
                await scheduler.wait_for_slices()
                status = store.slices.get_slice_status(capture.event.event_id)
                assert status.status == "completed" and status.attempts == 2
                assert not store.timeline.list_activity(user_id="alpha")
                perception.wakeup.assert_not_called()
                image_processor.observe = AsyncMock(
                    return_value=ScreenshotObservation("app", ("new fact",), (), True, False),
                )
                await gateway.slice.connect("alpha").publish("slice.image", {
                    "sha256": "b" * 64, "capture": {"platform": "ios"},
                })
                await scheduler.wait_for_slices()
                perception.wakeup.assert_called_once_with("alpha")

    asyncio.run(exercise())


def test_shutdown_leaves_inflight_screenshot_pending() -> None:
    async def exercise() -> None:
        entered = asyncio.Event()

        async def observe(*args: object) -> None:
            entered.set()
            await asyncio.Event().wait()

        with SQLiteStore() as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="phone", user_id="owner"))
            processor = SliceProcessor(store, image_processor=Mock(observe=observe))
            async with asyncio.timeout(2), RunScheduler(
                gateway, Mock(), slice_processor=processor,
            ):
                capture = await gateway.slice.connect("phone").publish("slice.image", {
                    "sha256": "a" * 64, "capture": {"platform": "ios"},
                })
                await entered.wait()
            status = store.slices.get_slice_status(capture.event.event_id)
            assert status.status == "pending" and status.attempts == 0

    asyncio.run(exercise())


def test_scheduler_recovers_an_exited_background_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def exercise() -> None:
        restarted = asyncio.Event()
        first_failure = asyncio.Event()

        class Model:
            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                yield AssistantMessage("ok")

        with SQLiteStore() as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="phone", user_id="owner"))
            gateway.register_conversation("chat", "owner")
            vault = MemoryVault(tmp_path / "vault")
            vault.initialize()
            model = Model()
            memory = MemoryWorker(store, {"owner": vault}, model, MemorySettings(), timezone="UTC")
            calls = 0
            run_memory = memory.run

            async def flaky(owner_id: str) -> None:
                nonlocal calls
                calls += 1
                if calls == 1:
                    first_failure.set()
                    raise OSError("unexpected scheduler failure")
                if calls == 2:
                    return
                if calls == 3:
                    raise asyncio.CancelledError
                restarted.set()
                await run_memory(owner_id)

            monkeypatch.setattr(memory, "run", flaky)
            monkeypatch.setattr("purin.events.runtime.scheduler._WORKER_RESTART_DELAY", 0.01)
            async with asyncio.timeout(2), RunScheduler(
                gateway, lambda _: AgentRunner(model), memory_worker=memory,
            ) as scheduler:
                await first_failure.wait()
                receipt = await gateway.conversation.connect("phone", "chat").send("hello")
                assert receipt.job_id
                assert (await scheduler.wait(receipt.job_id)).status == "completed"
                await restarted.wait()
                assert calls == 4

    asyncio.run(exercise())


def test_idle_dispatch_expires_unread_jobs_once_per_poll() -> None:
    async def exercise() -> None:
        with SQLiteStore() as store:
            queries: list[str] = []
            store._connection.set_trace_callback(queries.append)
            async with RunScheduler(EventGateway(store), Mock(), poll_interval=2, lease_seconds=30):
                await asyncio.sleep(0)
                updates = [sql for sql in queries if sql.startswith(
                    "UPDATE dispatch_jobs SET status='expired'"
                )]
                assert len(updates) == 1

    asyncio.run(exercise())


@pytest.mark.parametrize("role", ["perception", "memory"])
@pytest.mark.parametrize("pause_before", ["tick", "model_request"])
def test_scheduler_takeover_fences_old_background_ticks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, role: str, pause_before: str,
) -> None:
    async def exercise() -> None:
        now = datetime(2026, 2, 1, 2, 59, tzinfo=UTC)
        path = tmp_path / "events.sqlite"
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        old_ready, takeover = asyncio.Event(), asyncio.Event()
        finished = {name: asyncio.Event() for name in ("old", "replacement")}
        readers = []

        if pause_before == "model_request":
            emit = AgentRunner._emit

            async def pause_after_preparing(runner, event, *args, **kwargs):
                if (
                    not old_ready.is_set() and event.type == "message_start"
                    and isinstance(event.message, AssistantMessage)
                ):
                    old_ready.set()
                    await takeover.wait()
                return await emit(runner, event, *args, **kwargs)

            monkeypatch.setattr(AgentRunner, "_emit", pause_after_preparing)

        class Model:
            def __init__(self, name: str) -> None:
                self.name = name

            async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
                if any("test-device-result" in message.text for message in context.messages):
                    readers.append(self.name)
                if self.name == "replacement":
                    await finished["old"].wait()
                yield AssistantMessage("Done")

        def scheduler(store: SQLiteStore, name: str) -> RunScheduler:
            model = Model(name)
            memory = perception = None
            if role == "memory":
                memory = worker = MemoryWorker(
                    store, {"owner": vault}, model, MemorySettings(), timezone="UTC",
                )
            else:
                perception = worker = PerceptionWorker(
                    store, {"owner": vault}, model,
                    PerceptionAgentSettings(bucket_threshold=1, debounce_seconds=0), timezone="UTC",
                )
            check = worker._next_check

            async def controlled_tick(*args, **kwargs):
                if name == "old" and pause_before == "tick":
                    old_ready.set()
                    await takeover.wait()
                try:
                    return await check(*args, **kwargs)
                finally:
                    finished[name].set()

            worker._next_check = controlled_tick
            return RunScheduler(
                EventGateway(store), lambda _: AgentRunner(model), memory_worker=memory,
                perception_worker=perception, poll_interval=5, lease_seconds=30,
            )

        with (
            SQLiteStore(path, clock=lambda: now) as old,
            SQLiteStore(path, clock=lambda: now) as new,
        ):
            old.register_device(Device(device_id="phone", user_id="owner"))
            old.register_conversation("room", "owner")
            old.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
            with old.agent_runs.track("owner", role, "origin") as origin:
                old.remote_tools.create(
                    user_id="owner", conversation_id="room", device_id="phone",
                    tool="device_status", arguments={}, timeout_seconds=30,
                    run_id=origin.tool_run_id, call_id="test-device-result",
                )
            await EventGateway(old).perception.connect("phone").observe("activity", "test")
            now += timedelta(minutes=1)
            assert old.remote_tools.expire() == 1
            async with asyncio.timeout(3), scheduler(old, "old"):
                await old_ready.wait()
                now += timedelta(minutes=1)
                async with scheduler(new, "replacement"):
                    takeover.set()
                    await finished["replacement"].wait()
                    assert new._connection.execute(
                        "SELECT delivered_to FROM agent_tool_receipts"
                    ).fetchone()[0] is not None
                    assert readers == ["replacement"]
                    assert new._connection.execute(
                        "SELECT count(*) FROM agent_runs WHERE channel != 'origin' "
                        "AND status='completed'"
                    ).fetchone()[0] == 1

    asyncio.run(exercise())


def test_expired_background_owner_cannot_read_or_ack_results() -> None:
    now = datetime(2026, 2, 1, tzinfo=UTC)
    with SQLiteStore(clock=lambda: now) as store:
        store.sessions.acquire_scheduler("old", lease_seconds=1)
        with pytest.raises(SchedulerBusyError), store.agent_runs.track(
            "owner", "memory", "maintenance", owner_id="old", batch_key="due",
        ) as run:
            now += timedelta(seconds=2)
            with pytest.raises(SchedulerBusyError):
                run.pending_tool_receipts()
        assert store._connection.execute("SELECT status FROM agent_runs").fetchone()[0] == "failed"
