"""User-serial background learning from dialogue and historical record imports."""

import asyncio
import json
import logging
from collections.abc import Callable, Mapping
from datetime import datetime
from functools import partial
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from purin.agent import Model, UserMessage
from purin.agent.core.balance import BalanceAwareModel
from purin.agent.tools.event_query import create_event_query_tool
from purin.events.records.preprocess import aggregate, preprocess
from purin.events.runtime.account_worker import AccountWorkerLoop
from purin.events.runtime.agent_history import prepare_background_tools
from purin.events.runtime.memory_agent import MemoryAgentRunner
from purin.events.runtime.memory_diaries import list_pending_diaries, reviewed_versions
from purin.events.storage.profiles import ProfileInput, ProfileStatus
from purin.events.storage.repositories.memory import MemorySchedule
from purin.events.storage.repositories.records import RecordItem
from purin.events.storage.sqlite import SQLiteStore
from purin.logging import log_context
from purin.memory import MemoryVault

if TYPE_CHECKING:
    from purin.agent.core.activity import RoleActivity
    from purin.agent.tools.registry import BackgroundToolFactory
    from purin.config.models import MemorySettings

logger = logging.getLogger(__name__)
_DIALOGUE_SETTLE_SECONDS = 90.0


def _pages(text: str, limit: int) -> tuple[str, ...]:
    """Never discard the tail of an oversized user message or imported document."""
    if limit < 1:
        raise ValueError("Memory batch budget cannot hold source metadata")
    return tuple(text[index:index + limit] for index in range(0, len(text), limit)) or ("",)


class MemoryWorker:
    def __init__(
        self,
        store: SQLiteStore,
        vaults: Mapping[str, MemoryVault],
        model: Model,
        settings: "MemorySettings",
        *,
        timezone: str,
        keep_active_daily_days: int = 2,
        tool_factory: "BackgroundToolFactory | None" = None,
    ) -> None:
        self.store = store
        self.vaults = dict(vaults)
        self.model = BalanceAwareModel.wrap(model)
        self.settings = settings
        self.zone = ZoneInfo(timezone)
        self.keep_active_daily_days = max(1, keep_active_daily_days)
        self.tool_factory = tool_factory
        self.activity: RoleActivity | None = None
        self._loop = AccountWorkerLoop(self.vaults, "memory", max_backoff=3600)
        self._locks = {user: asyncio.Lock() for user in self.vaults}
        self._agents = {
            user: MemoryAgentRunner(
                self.model, vault, settings,
                event_query=create_event_query_tool(store, user),
            )
            for user, vault in self.vaults.items()
        }

    @property
    def retrying(self) -> bool:
        return self._loop.retrying

    def wakeup(self, user_id: str | None = None) -> None:
        self._loop.wakeup(user_id)

    async def _run(
        self,
        user: str,
        channel: str,
        text: str,
        now: datetime,
        *,
        batch_key: str,
        room: str | None = None,
        owner_id: str | None,
        start_progress: Callable[[], None] | None = None,
        commit_progress: Callable[[], None] | None = None,
    ) -> None:
        versions: set[str] = set()

        def finish() -> None:
            if commit_progress is not None:
                commit_progress()
            if versions:
                self.store.memory.record_review(user, versions)

        with self.store.agent_runs.track(
            user,
            "memory",
            channel,
            batch_key=batch_key,
            owner_id=owner_id,
            start_progress=start_progress,
            commit_progress=finish if channel == "maintenance" else commit_progress,
        ) as run, log_context(user_id=user, conversation_id=room):
            tools, receipts = prepare_background_tools(run, user, self.tool_factory)
            run.append(UserMessage(text, origin="整理资料"))
            receipt_messages = tuple(
                UserMessage(f"【新到的记忆工具回执】\n{value}", origin="工具回执")
                for value in receipts
            )
            for message in receipt_messages:
                run.append(message)
            result = await self._agents[user].run(
                channel,
                text,
                today=now.astimezone(self.zone).date(),
                run_id=run.tool_run_id,
                tools=tools,
                tool_receipts=receipt_messages,
                record_message=run.append,
                activity=self.activity,
                validate_run=run.require_owner,
            )
            if channel == "maintenance":
                versions.update(reviewed_versions(result.messages))

    def _record_pieces(self, item: RecordItem, owner_id: str | None) -> tuple[str, ...] | None:
        header = json.dumps({
            "item_id": item.item_id,
            "source": item.source_name,
            "record_type": item.record_type,
            "occurred_at": item.occurred_at.isoformat(),
            "title": item.title[:128] if item.title else None,
        }, ensure_ascii=False) + "\n"
        available = self.settings.max_batch_chars - len(header) - 32
        if available < 1:
            raise ValueError("Memory batch budget cannot hold source metadata")
        result = preprocess(
            item, self.store.records.payload(item), max_chars=min(16_000, available),
            previous=self.store.records.previous_payload(item),
        )
        if result.filtered_reason is not None:
            self.store.records.mark(
                item.user_id, [item.item_id], status="filtered", error=result.filtered_reason,
                owner_id=owner_id,
            )
            return None
        return tuple(
            header + f"[资料分片 {index + 1}]\n" + page
            for index, page in enumerate(result.texts)
        )

    async def _records(
        self, user: str, now: datetime, owner_id: str | None,
        pending: tuple[RecordItem, ...], pinned: bool,
    ) -> bool:
        record_type = pending[0].record_type
        interrupted = [item.item_id for item in pending if pinned or item.attempts > 0]
        if interrupted:
            self.store.records.fail(user, interrupted, error="interrupted", owner_id=owner_id)
            return True
        group: list[tuple[RecordItem, str]] = []
        pages: list[list[tuple[RecordItem, str]]] = []
        size = 0
        filtered = False
        for item in pending:
            if item.record_type != record_type:
                continue
            try:
                texts = self._record_pieces(item, owner_id)
            except Exception as exc:
                self.store.records.fail(
                    user, [item.item_id], error=type(exc).__name__, owner_id=owner_id,
                )
                return True
            if texts is None:
                filtered = True
                continue
            # Keep a multi-page record together, committing its status after its last page.
            if len(texts) > 1:
                if not group:
                    pages = [[(item, text)] for text in texts]
                break
            addition = len(texts[0]) + (2 if group else 0)
            if group and size + addition > self.settings.max_batch_chars:
                break
            group.append((item, texts[0]))
            size += addition
        if group:
            pages = [group]
        if not pages:
            return filtered
        ids = tuple(item.item_id for item, _ in pages[0])
        channel = f"record:{record_type}"
        self.store.records.start(user, ids, owner_id=owner_id)
        finish = partial(self.store.records.mark, user, ids, status="processed", owner_id=owner_id)
        for page, batch in enumerate(pages):
            batch_key = json.dumps((ids, page), separators=(",", ":"))
            try:
                await self._run(
                    user, channel, aggregate(batch, payload=self.store.records.payload), now,
                    batch_key=batch_key, owner_id=owner_id,
                    commit_progress=finish if page == len(pages) - 1 else None,
                )
            except Exception as exc:
                self.store.records.fail(
                    user, ids, error=type(exc).__name__, owner_id=owner_id,
                )
                return True
        await self.vaults[user].snapshot("后台历史记录整理")
        return True

    def _dialogue_pages(self, rows: tuple[ProfileInput, ...]) -> tuple[list[str], int]:
        pages: list[str] = []
        size = 0
        through = 0
        for row in rows:
            header = json.dumps({
                "event_id": row.event_id,
                "conversation_id": row.conversation_id,
                "occurred_at": row.occurred_at.isoformat(),
            }, ensure_ascii=False) + "\n用户原话：\n"
            context = (
                "\nprevious_reply（仅供上下文）：\n" + row.previous_reply[:2000]
                if row.previous_reply else ""
            )
            available = self.settings.max_batch_chars - len(header) - len(context) - 32
            if available < 1:
                context = ""
                available = self.settings.max_batch_chars - len(header) - 32
            row_pages = [header + page + context for page in _pages(row.text, available)]
            row_size = sum(len(page) + 2 for page in row_pages)
            if pages and size + row_size > self.settings.max_batch_chars:
                break
            pages.extend(row_pages)
            size += row_size
            through = row.seq
        return pages, through

    async def _dialogue(self, user: str, state: ProfileStatus, owner_id: str | None) -> bool:
        rows = self.store.memory.profile_inputs(user, after=state.cursor, through=state.latest_seq)
        if not rows:
            return False
        pages, through = self._dialogue_pages(rows)
        # The only group that can span multiple batches is one oversized dialogue entry.
        rooms = {row.conversation_id for row in rows if row.seq <= through}
        room = next(iter(rooms)) if len(rooms) == 1 else None
        current: list[str] = []
        size = 0
        batches: list[str] = []
        for page in pages:
            if current and size + len(page) + 2 > self.settings.max_batch_chars:
                batches.append("\n\n".join(current))
                current, size = [], 0
            current.append(page)
            size += len(page) + (2 if len(current) > 1 else 0)
        if current:
            batches.append("\n\n".join(current))

        for batch_number, text in enumerate(batches):
            consume = partial(self.store.memory.consume_dialogue, user, state.cursor, through)
            try:
                await self._run(
                    user,
                    "conversation",
                    text,
                    state.now,
                    room=room,
                    batch_key=f"{state.cursor}:{batch_number}",
                    owner_id=owner_id,
                    start_progress=consume if batch_number == 0 else None,
                )
            except Exception:
                # The failed attempt is in Agent运行. Its claimed source window is terminal.
                if self.store.memory.profile_status(user).cursor < through:
                    raise
                return True
        await self.vaults[user].snapshot("后台主会话记忆整理")
        return True

    def _dialogue_wait(
        self, user: str, state: ProfileStatus, now: datetime, plan_due: bool
    ) -> float:
        if state.latest_seq <= state.cursor:
            return float("inf")
        if plan_due:
            return 0.0
        active_chat = self.store._connection.execute(
            "SELECT 1 FROM dispatch_jobs WHERE user_id=? AND layer='conversation' "
            "AND status IN ('queued','running') LIMIT 1",
            (user,),
        ).fetchone()
        if active_chat is not None:
            return min(5.0, self.settings.poll_interval)
        row = self.store._connection.execute(
            "SELECT MAX(coalesce("
            "  json_extract(e.data,'$.received_at'),"
            "  json_extract(e.data,'$.occurred_at')"
            ")) FROM dialogue_entries d "
            "JOIN conversation_events e ON e.event_id=d.event_id "
            "WHERE d.user_id=? AND d.seq>?",
            (user, state.cursor),
        ).fetchone()
        stamp = row[0] if row else None
        if not isinstance(stamp, str):
            return 0.0
        elapsed = (now - datetime.fromisoformat(stamp)).total_seconds()
        if elapsed >= _DIALOGUE_SETTLE_SECONDS:
            return 0.0
        return _DIALOGUE_SETTLE_SECONDS - max(0.0, elapsed)

    def _clear_legacy_diaries(self, user: str, owner_id: str | None) -> None:
        for key, _ in self.store.memory.diary_finalizations(user):
            self.store.memory.finish_diaries(user, key, owner_id)

    async def process_user(self, user: str, *, owner_id: str | None = None) -> bool:
        return await self._next_check(user, owner_id) == 0

    async def _next_check(self, user: str, owner_id: str | None) -> float:
        async with self._locks[user]:
            if self.model.paused:
                return self.settings.poll_interval
            self._clear_legacy_diaries(user, owner_id)
            plan = self.store.memory.schedule(user)
            now = self.store.now_utc()
            remaining = (plan.next_run_at - now).total_seconds()
            pending, pinned = self.store.records.pending_work(user)
            state = self.store.memory.profile_status(user)
            dialogue_wait = self._dialogue_wait(user, state, now, remaining <= 0)
            if remaining > 0 and not pending and dialogue_wait > 0:
                return min(remaining, dialogue_wait, self.settings.poll_interval)
            scheduled = plan if remaining <= 0 else None
            ready_dialogue = state if dialogue_wait <= 0 else None
            finished_at: datetime | None = None

            async def process() -> float:
                nonlocal finished_at
                try:
                    return await self._process_work(
                        user, now, owner_id, pending, pinned, ready_dialogue, scheduled
                    )
                finally:
                    finished_at = self.store.now_utc()

            work = asyncio.create_task(process())
            try:
                while not work.done():
                    timeout = self.settings.poll_interval
                    if plan != scheduled:
                        remaining = (plan.next_run_at - self.store.now_utc()).total_seconds()
                        timeout = min(remaining, timeout)
                    await self._loop.wait_for_work_or_wakeup(user, work, timeout)
                    plan = self.store.memory.schedule(user)
                    busy_through = finished_at or self.store.now_utc()
                    if plan != scheduled and plan.next_run_at <= busy_through:
                        self.store.memory.finish_schedule(
                            user, plan, owner_id, through=busy_through,
                        )
                        plan = self.store.memory.schedule(user)
                return work.result()
            finally:
                work.cancel()
                await asyncio.gather(work, return_exceptions=True)

    async def _process_work(
        self,
        user: str,
        now: datetime,
        owner_id: str | None,
        pending: tuple[RecordItem, ...],
        pinned: bool,
        ready_dialogue: ProfileStatus | None,
        plan: MemorySchedule | None,
    ) -> float:
        worked = await self._records(user, now, owner_id, pending, pinned) if pending else False
        if (
            not worked
            and ready_dialogue is not None
            and ready_dialogue.latest_seq > ready_dialogue.cursor
        ):
            worked = await self._dialogue(user, ready_dialogue, owner_id)
            if not worked and plan is None:
                return self.settings.poll_interval
        if worked or plan is None:
            return 0
        key = plan.next_run_at.isoformat()
        if not self.store.agent_runs.memory_attempted(user, "maintenance", key):
            evidence = await asyncio.to_thread(
                list_pending_diaries,
                self.vaults[user],
                now.astimezone(self.zone).date(),
                self.keep_active_daily_days,
                self.store.memory.reviewed_diaries(user),
            )
            try:
                await self._run(
                    user,
                    "maintenance",
                    evidence,
                    now,
                    batch_key=key,
                    owner_id=owner_id,
                )
                await self.vaults[user].snapshot("定时记忆整理")
            except Exception:
                if not self.store.agent_runs.memory_attempted(user, "maintenance", key):
                    raise
        self.store.memory.finish_schedule(user, plan, owner_id)
        return 0

    async def run(self, owner_id: str) -> None:
        await self._loop.run(partial(self._next_check, owner_id=owner_id))
