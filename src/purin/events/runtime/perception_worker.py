"""独立于主 Agent 调度队列的后台感知 Worker（按显著性积分桶唤醒）。"""

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping
from functools import partial
from hashlib import sha256
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from pydantic import ValidationError

from purin.agent import AgentContext, Model, ModelEvent, ToolResultMessage
from purin.agent.tools.perception import create_perception_read_tool
from purin.events.core.salience import evaluate_bucket
from purin.events.runtime.account_worker import AccountWorkerLoop
from purin.events.runtime.agent_history import prepare_background_tools
from purin.events.runtime.perception_agent import (
    PerceptionAgentRunner,
    PerceptionPublication,
    parse_blackboard_text,
)
from purin.events.storage.repositories.agent_runs import AgentRun
from purin.events.storage.repositories.perception_agent import IndexedActivity
from purin.events.storage.sqlite import SQLiteStore
from purin.logging import log_context
from purin.memory import MemoryVault
from purin.memory.security import MemoryContentError

if TYPE_CHECKING:
    from purin.agent.core.activity import RoleActivity
    from purin.agent.tools.registry import BackgroundToolFactory
    from purin.config.models import PerceptionAgentSettings

logger = logging.getLogger(__name__)


class _PerceptionRunModel:
    """Record activities at the model boundary, including tool results on later turns."""

    def __init__(self, model: Model, run: AgentRun) -> None:
        self.model = model
        self.run = run
        self.batch: tuple[IndexedActivity, ...] = ()
        self.tool_results: dict[str, tuple[IndexedActivity, ...]] = {}

    def stage_batch(self, activities: tuple[IndexedActivity, ...]) -> None:
        self.batch = activities

    def stage_tool_result(self, call_id: str, activities: tuple[IndexedActivity, ...]) -> None:
        self.tool_results[call_id] = activities

    def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        if self.batch:
            self.run.record_reads("batch", self.batch)
            self.batch = ()
        if self.tool_results:
            # Tool execution may finish on the last permitted turn, or be cancelled
            # before the next request. Only receipts in this request count as reads.
            start = len(context.messages)
            while start and isinstance(context.messages[start - 1], ToolResultMessage):
                start -= 1
            reads: list[IndexedActivity] = []
            for message in context.messages[start:]:
                if isinstance(message, ToolResultMessage) and not message.is_error:
                    reads.extend(self.tool_results.get(message.tool_call_id, ()))
            self.run.record_reads("tool", reads)
            self.tool_results.clear()
        return self.model.stream(context)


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
        tool_factory: "BackgroundToolFactory | None" = None,
    ) -> None:
        self.store = store
        self.vaults = dict(vaults)
        self.model = model
        self.settings = settings
        self.timezone = timezone
        self.tool_factory = tool_factory
        self.activity: RoleActivity | None = None
        self._loop = AccountWorkerLoop(self.vaults, "perception", max_backoff=600)
        self._locks = {user: asyncio.Lock() for user in self.vaults}

    @property
    def retrying(self) -> bool:
        return self._loop.retrying

    def wakeup(self, user_id: str | None = None) -> None:
        self._loop.wakeup(user_id)

    async def _publish_pending(self, user: str, owner_id: str | None) -> None:
        repository = self.store.perception_agent
        pending = repository.pending_publication(user)
        if pending is None:
            return
        run_id, document = pending
        error = None
        board_hash = None
        try:
            publication = PerceptionPublication.model_validate_json(document)
        except ValidationError:
            # ValidationError includes the original input. Keep it out of logs and history.
            error = "感知发布失败，待发布文档格式无效"
        else:
            today = self.store.now_utc().astimezone(ZoneInfo(self.timezone)).date()
            try:
                await publication.publish(
                    self.vaults[user], today=today,
                    is_current=partial(repository.publication_is_current, user, run_id, owner_id),
                )
                if user in self.store.support.users and self.store.support.cfg.allow_perception:
                    board, _ = await asyncio.to_thread(self.vaults[user].read_blackboard)
                    body = parse_blackboard_text(board).body.strip()
                    if body:
                        board_hash = sha256(body.encode()).hexdigest()
            except MemoryContentError as exc:
                error = f"感知发布失败，{exc}"
        # Only deterministic document errors are terminal. I/O and lease errors
        # leave the publication pending for retry without rerunning the model.
        repository.finish_publication(user, run_id, owner_id, error=error,board_hash=board_hash)
        if error is not None:
            logger.warning("%s", error, extra={"user_id": user, "run_id": run_id})

    async def process_user(
        self, user: str, *, force: bool = False, owner_id: str | None = None,
    ) -> tuple[bool, float]:
        """评估单用户积分桶并在满足条件时执行一次感知归纳，返回 (是否已执行, 建议等待秒数)。"""
        if user not in self.vaults:
            return False, 0.0
        async with self._locks[user]:
            repository = self.store.perception_agent
            await self._publish_pending(user, owner_id)
            state = await repository.refresh_bucket(
                user,
                owner_id=owner_id,
                routine_batch_cap=self.settings.routine_batch_cap,
                threshold=self.settings.bucket_threshold,
            )
            now = self.store.now_utc()
            threshold = state.active_threshold or self.settings.bucket_threshold
            if not force and state.active_threshold is None:
                decision = evaluate_bucket(
                    bucket_score=state.bucket_score,
                    urgent_pending=state.urgent_pending,
                    pending_since=state.pending_since,
                    last_run_at=state.last_run_at,
                    now=now.timestamp(),
                    threshold=threshold,
                    debounce_seconds=self.settings.debounce_seconds,
                    cooldown_seconds=self.settings.cooldown_seconds,
                )
                if not decision.ready:
                    return False, decision.wait_seconds

            worked = False
            continuation = state.processed_seq > state.bucket_start_seq
            anchor_seq = None if continuation else repository.threshold_anchor(state, threshold)
            through_seq = state.processed_seq
            while through_seq < state.scored_seq:
                after_seq = through_seq
                through_seq, activities = repository.pending_page(
                    user,
                    after_seq=after_seq,
                    through_seq=state.scored_seq,
                )
                if activities:
                    with repository.track_page(
                        user,
                        after_seq=after_seq,
                        through_seq=through_seq,
                        bucket_score=state.bucket_score,
                        threshold=threshold,
                        anchor_seq=None if continuation else anchor_seq,
                        is_continuation=continuation,
                        owner_id=owner_id,
                    ) as run:
                        continuation = True
                        rooms = {activity.item.conversation_id for activity in activities}
                        room = next(iter(rooms)) if len(rooms) == 1 else None
                        tools, receipts = prepare_background_tools(
                            run, user, room, self.tool_factory
                        )
                        model = _PerceptionRunModel(self.model, run)
                        agent = PerceptionAgentRunner(
                            model, self.vaults[user], timezone=self.timezone,
                            max_blackboard_chars=self.settings.max_blackboard_chars,
                            model_timeout=self.settings.model_timeout,
                            perception_read=create_perception_read_tool(
                                self.store, user, self.timezone, on_result=model.stage_tool_result
                            ),
                        )
                        with log_context(user_id=user, conversation_id=room):
                            await agent.run(
                                activities,
                                now=self.store.now_utc(),
                                run_id=run.tool_run_id,
                                tools=tools,
                                tool_receipts=receipts,
                                on_batch_input=model.stage_batch,
                                record_message=run.append,
                                record_input=run.append,
                                activity=self.activity,
                                stage_publication=run.stage_perception_publication,
                                validate_run=run.require_owner,
                            )
                    await self._publish_pending(user, owner_id)
                    worked = True
                else:
                    repository.acknowledge(user, through_seq, owner_id=owner_id)
                await asyncio.sleep(0)
            return worked, 0.0

    async def run(self, owner_id: str | None = None) -> None:
        if not self.vaults or not self.settings.enabled:
            return
        await self._loop.run(partial(self._next_check, owner_id=owner_id))

    async def _next_check(self, user: str, owner_id: str | None) -> float:
        worked, wait_seconds = await self.process_user(user, owner_id=owner_id)
        if worked:
            return 0
        if wait_seconds > 0:
            return min(self.settings.poll_interval, max(0.05, wait_seconds))
        return self.settings.poll_interval
