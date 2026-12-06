"""独立于主 Agent 调度队列的后台感知 Worker（按显著性积分桶唤醒）。"""

import asyncio
import logging
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from purin.agent import Model
from purin.events.core.salience import evaluate_bucket
from purin.events.runtime.perception_agent import MAX_ACTIVITY_CHARS, PerceptionAgentRunner
from purin.events.storage.repositories.perception_agent import IndexedActivity
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault

if TYPE_CHECKING:
    from purin.config.models import PerceptionAgentSettings

logger = logging.getLogger(__name__)


def _inference_batches(
    activities: tuple[IndexedActivity, ...], zone: ZoneInfo
) -> Iterator[list[IndexedActivity]]:
    batch: list[IndexedActivity] = []
    size = 0
    day = None
    for activity in activities:
        activity_day = activity.item.occurred_at.astimezone(zone).date()
        if batch and (activity_day != day or size + len(activity.line) > MAX_ACTIVITY_CHARS):
            yield batch
            batch = []
            size = 0
        batch.append(activity)
        size += len(activity.line) + 1  # Include the separator before the next activity.
        day = activity_day
    if batch:
        yield batch


class PerceptionWorker:
    """按用户独立运行感知归纳，不占用主 Agent 的 dispatch_jobs 或会话锁。"""

    def __init__(
        self,
        store: SQLiteStore,
        vaults: Mapping[str, MemoryVault],
        model: Model,
        settings: "PerceptionAgentSettings",
        *,
        timezone: str,
    ) -> None:
        self.store = store
        self.vaults = dict(vaults)
        self.model = model
        self.settings = settings
        self.timezone = timezone
        self._wakes = {user: asyncio.Event() for user in self.vaults}
        self._locks = {user: asyncio.Lock() for user in self.vaults}
        self._agents = {
            user: PerceptionAgentRunner(
                model,
                vault,
                timezone=timezone,
                max_blackboard_chars=settings.max_blackboard_chars,
                model_timeout=settings.model_timeout,
            )
            for user, vault in self.vaults.items()
        }

    def wakeup(self) -> None:
        for wake in self._wakes.values():
            wake.set()

    async def process_user(self, user: str, *, force: bool = False) -> tuple[bool, float]:
        """评估单用户积分桶并在满足条件时执行一次感知归纳，返回 (是否已执行, 建议等待秒数)。"""
        if user not in self._agents:
            return False, 0.0
        async with self._locks[user]:
            repository = self.store.perception_agent
            state = await repository.refresh_bucket(
                user,
                routine_batch_cap=self.settings.routine_batch_cap,
                threshold=self.settings.bucket_threshold,
            )
            now = self.store.now_utc()
            if not force:
                decision = evaluate_bucket(
                    bucket_score=state.bucket_score,
                    urgent_pending=state.urgent_pending,
                    pending_since=state.pending_since,
                    last_run_at=state.last_run_at,
                    now=now.timestamp(),
                    threshold=self.settings.bucket_threshold,
                    debounce_seconds=self.settings.debounce_seconds,
                    cooldown_seconds=self.settings.cooldown_seconds,
                )
                if not decision.ready:
                    return False, decision.wait_seconds

            worked = False
            through_seq = state.processed_seq
            while through_seq < state.scored_seq:
                through_seq, activities = repository.pending_page(
                    user,
                    after_seq=through_seq,
                    through_seq=state.scored_seq,
                    timezone=self.timezone,
                )
                for batch in _inference_batches(activities, ZoneInfo(self.timezone)):
                    with self.store.agent_runs.track(user, "perception", "activity") as run:
                        dialogue_seq, dialogue_tail = repository.recent_dialogue_tail(user)
                        await self._agents[user].run(
                            batch,
                            dialogue_seq=dialogue_seq,
                            dialogue_tail=dialogue_tail,
                            now=self.store.now_utc(),
                            record_message=run.append,
                        )
                        repository.acknowledge(user, batch[-1].seq)
                    worked = True
                # A full page can end with filtered rows, or contain only filtered rows.
                if not activities or through_seq > activities[-1].seq:
                    repository.acknowledge(user, through_seq)
                await asyncio.sleep(0)
            return worked, 0.0

    async def run(self) -> None:
        if not self.vaults or not self.settings.enabled:
            return
        tasks = [
            asyncio.create_task(self._run_user(user), name=f"purin-perception-{user}")
            for user in self.vaults
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _run_user(self, user: str) -> None:
        failures = 0
        wake = self._wakes[user]
        while True:
            wake.clear()
            try:
                worked, wait_seconds = await self.process_user(user)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                failures += 1
                delay = min(600.0, 5.0 * 2 ** min(failures - 1, 7))
                logger.warning(
                    "感知 Agent 归纳失败，稍后重试",
                    extra={"user_id": user, "error_type": type(exc).__name__},
                )
                await asyncio.sleep(delay)
            else:
                failures = 0
                if worked:
                    await asyncio.sleep(0)
                    continue
                timeout = self.settings.poll_interval
                if wait_seconds > 0:
                    timeout = min(timeout, max(0.05, wait_seconds))
                try:
                    await asyncio.wait_for(wake.wait(), timeout=timeout)
                except TimeoutError:
                    pass
