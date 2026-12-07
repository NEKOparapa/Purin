"""User-serial background learning from dialogue and historical record imports."""

import asyncio
import json
import logging
from collections.abc import Mapping
from dataclasses import replace
from datetime import date, datetime, timedelta
from functools import partial
from pathlib import PurePosixPath
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from purin.agent import Model, UserMessage
from purin.agent.tools.perception import create_perception_read_tool
from purin.events.records.preprocess import aggregate, preprocess
from purin.events.runtime.account_worker import AccountWorkerLoop
from purin.events.runtime.agent_history import prepare_background_tools
from purin.events.runtime.memory_agent import MemoryAgentRunner
from purin.events.storage.profiles import ProfileInput, ProfileStatus
from purin.events.storage.repositories.memory import MemorySchedule
from purin.events.storage.repositories.records import RecordItem
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault, content_hash
from purin.memory.frontmatter import (
    daily_reference,
    parse_frontmatter,
    serialize_frontmatter,
    split_frontmatter,
)

if TYPE_CHECKING:
    from purin.agent.tools.registry import BackgroundToolFactory
    from purin.config.models import MemorySettings

logger = logging.getLogger(__name__)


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
        self.model = model
        self.settings = settings
        self.zone = ZoneInfo(timezone)
        self.keep_active_daily_days = max(1, keep_active_daily_days)
        self.tool_factory = tool_factory
        self._loop = AccountWorkerLoop(self.vaults, "memory", max_backoff=3600)
        self._locks = {user: asyncio.Lock() for user in self.vaults}
        self._agents = {
            user: MemoryAgentRunner(
                model, vault, settings,
                perception_read=create_perception_read_tool(store, user, timezone),
            )
            for user, vault in self.vaults.items()
        }

    def wakeup(self, user_id: str | None = None) -> None:
        self._loop.wakeup(user_id)

    async def _run(
        self, user: str, channel: str, text: str, now: datetime, *, batch_key: str,
        room: str | None = None, owner_id: str | None,
    ) -> None:
        with self.store.agent_runs.track(
            user, "memory", channel, batch_key=batch_key, owner_id=owner_id,
        ) as run:
            tools, receipts = prepare_background_tools(run, user, room, self.tool_factory)
            run.append(UserMessage(text, origin="整理资料"))
            receipt_messages = tuple(
                UserMessage(f"【新到的记忆工具回执】\n{value}", origin="工具回执")
                for value in receipts
            )
            for message in receipt_messages:
                run.append(message)
            await self._agents[user].run(
                channel, text, today=now.astimezone(self.zone).date(),
                run_id=run.tool_run_id, tools=tools, tool_receipts=receipt_messages,
                record_message=run.append,
                validate_run=run.require_owner,
            )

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
        group: list[tuple[RecordItem, str]] = []
        pages: list[list[tuple[RecordItem, str]]] = []
        size = 0
        filtered = False
        # Failures with no submitted actions can split to isolate a poison item.
        retrying = pending[0].attempts > 0
        for item in pending:
            if item.record_type != record_type:
                continue
            if group and not pinned and (retrying or item.attempts > 0):
                break
            try:
                texts = self._record_pieces(item, owner_id)
            except Exception as exc:
                self.store.records.fail(
                    user, [row.item_id for row in pending] if pinned else [item.item_id],
                    error=type(exc).__name__, owner_id=owner_id, preserve_group=pinned,
                )
                raise
            if texts is None:
                filtered = True
                continue
            # Keep a multi-page item on its own so retrying its first page does
            # not regroup it with the tail of a different, already completed item.
            if len(texts) > 1:
                if not group:
                    pages = [[(item, text)] for text in texts]
                break
            addition = len(texts[0]) + (2 if group else 0)
            if group and not pinned and size + addition > self.settings.max_batch_chars:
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
        for page, batch in enumerate(pages):
            batch_key = json.dumps((ids, page), separators=(",", ":"))
            try:
                await self._run(
                    user, channel, aggregate(batch, payload=self.store.records.payload), now,
                    batch_key=batch_key, owner_id=owner_id,
                )
            except Exception as exc:
                keep_batch = self.store.agent_runs.has_record_actions(user, channel, batch_key)
                self.store.records.fail(
                    user, ids, error=type(exc).__name__, owner_id=owner_id,
                    preserve_group=keep_batch,
                )
                raise
        self.store.records.mark(user, ids, status="processed", owner_id=owner_id)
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
        batch_number = 0
        for page in pages:
            if current and size + len(page) + 2 > self.settings.max_batch_chars:
                await self._run(user, "conversation", "\n\n".join(current), state.now, room=room,
                                batch_key=f"{state.cursor}:{batch_number}", owner_id=owner_id)
                batch_number += 1
                current, size = [], 0
            current.append(page)
            size += len(page) + (2 if len(current) > 1 else 0)
        if current:
            await self._run(user, "conversation", "\n\n".join(current), state.now, room=room,
                            batch_key=f"{state.cursor}:{batch_number}", owner_id=owner_id)
        advanced = self.store.memory.advance_memory_cursor(
            user, after=state.cursor, through=through, owner_id=owner_id
        )
        if advanced:
            await self.vaults[user].snapshot("后台主会话记忆整理")
        return advanced

    async def _daily_behaviors(
        self, user: str, now: datetime, scheduled_for: datetime, owner_id: str | None,
    ) -> bool:
        """整理历史 note/daily/YYYY-MM-DD.md 行为档案，并将超期文档移入 note/archive/daily/。"""
        vault = self.vaults[user]
        today = now.astimezone(self.zone).date()
        archive_cutoff = today - timedelta(days=self.keep_active_daily_days)
        items = await asyncio.to_thread(vault.list_files, "note/daily", recursive=False)
        worked = False
        for item in items:
            if item["is_dir"]:
                continue
            path = str(item["path"])
            stem = PurePosixPath(path).stem
            try:
                file_date = date.fromisoformat(stem)
            except ValueError:
                continue
            if stem != file_date.isoformat() or file_date >= today:
                continue
            try:
                text = await asyncio.to_thread(vault.read_text, path)
                meta = parse_frontmatter(text, path=path, modified=file_date)
                _, body = split_frontmatter(text)
            except FileNotFoundError:
                continue
            except ValueError as exc:
                logger.warning("跳过无法读取的行为档案 %s (%s)", path, type(exc).__name__)
                continue
            needs_archive = file_date <= archive_cutoff
            needs_review = meta.review_at is not None and meta.review_at <= today
            if not needs_review and not needs_archive:
                continue
            if needs_archive and not needs_review:
                # Legacy diaries may have no review date. An edit also invalidates a past review.
                current = serialize_frontmatter(replace(meta, reviewed_hash=None), body)
                needs_review = meta.reviewed_hash != content_hash(current)
            if needs_review:
                source = daily_reference(text)
                header = f"行为记录文件：{path}（日期：{stem}）"
                # Even the largest possible page count has at most this many digits.
                digits = len(str(len(source)))
                header_chars = len(header + " 第 / 页\n\n") + 2 * digits
                available = self.settings.max_batch_chars - header_chars
                pages = _pages(source, available)
                batch = f"{scheduled_for.isoformat()}:{stem}:{meta.review_at}"
                for number, page in enumerate(pages, start=1):
                    evidence = f"{header} 第 {number}/{len(pages)} 页\n\n{page}"
                    # Page one retains the key used by earlier versions for this review.
                    await self._run(
                        user, "daily_behavior", evidence, now, owner_id=owner_id,
                        batch_key=batch if number == 1 else f"{batch}:page:{number}",
                    )
            updated_meta = replace(
                meta,
                status="archived" if needs_archive else meta.status,
                review_at=None,
                reviewed_hash=None,
                updated_at=today,
            )
            version = content_hash(serialize_frontmatter(updated_meta, body))
            rewritten = serialize_frontmatter(replace(updated_meta, reviewed_hash=version), body)
            if rewritten != text:
                await vault.write(
                    "replace" if text else "insert",
                    path,
                    actor="memory_agent",
                    channel="daily_behavior",
                    reason=f"完成 {file_date.isoformat()} 日常行为档案复盘标记",
                    old_text=text,
                    new_text=rewritten,
                    content=rewritten,
                    expected_hash=content_hash(text),
                )
            if needs_archive:
                archive_path = f"note/archive/daily/{stem}.md"
                revision = 1
                while True:
                    try:
                        await vault.write(
                            "rename",
                            path,
                            new_path=archive_path,
                            actor="memory_agent",
                            channel="daily_behavior",
                            reason=f"归档已整理的日常行为记录 {stem}",
                            expected_hash=content_hash(rewritten),
                        )
                        break
                    except FileExistsError:
                        # Late uploads can create another diary for an already archived day.
                        revision += 1
                        archive_path = f"note/archive/daily/{stem}-{revision}.md"
            await vault.snapshot(f"整理归档日常行为档案 {stem}")
            worked = True
        return worked

    async def process_user(self, user: str, *, owner_id: str | None = None) -> bool:
        return await self._next_check(user, owner_id) == 0

    async def _next_check(self, user: str, owner_id: str | None) -> float:
        async with self._locks[user]:
            plan = self.store.memory.schedule(user)
            now = self.store.now_utc()
            remaining = (plan.next_run_at - now).total_seconds()
            pending, pinned = self.store.records.pending_work(user)
            if remaining > 0 and not pending:
                return min(remaining, self.settings.poll_interval)
            scheduled = plan if remaining <= 0 else None
            finished_at: datetime | None = None

            async def process() -> float:
                nonlocal finished_at
                try:
                    return await self._process_work(user, now, owner_id, pending, pinned, scheduled)
                finally:
                    finished_at = self.store.now_utc()

            work = asyncio.create_task(process())
            try:
                while not work.done():
                    # The due plan that started this work stays pending until maintenance
                    # succeeds. Skip other occurrences while busy, including an edited plan.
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
        self, user: str, now: datetime, owner_id: str | None,
        pending: tuple[RecordItem, ...], pinned: bool, plan: MemorySchedule | None,
    ) -> float:
        worked = await self._records(user, now, owner_id, pending, pinned) if pending else False
        if plan is None:
            return 0
        state = self.store.memory.profile_status(user)
        if not worked and state.latest_seq > state.cursor:
            worked = await self._dialogue(user, state, owner_id)
            if not worked:
                return self.settings.poll_interval
        if not worked:
            worked = await self._daily_behaviors(user, state.now, plan.next_run_at, owner_id)
        maintenance_key = plan.next_run_at.isoformat()
        retry = self.store.agent_runs.unfinished_memory_receipt_batch(user)
        if retry is not None and (worked or retry != ("maintenance", maintenance_key)):
            # New inputs can keep arriving, or the original plan may no longer exist.
            # Give its receipts a turn with their original action identity.
            channel, batch_key = retry
            await self._run(user, channel, "处理上次整理尚未确认的工具回执。", state.now,
                            batch_key=batch_key, owner_id=owner_id)
            return 0
        if worked:
            return 0
        await self._run(user, "maintenance", "执行计划中的记忆整理。", state.now,
                        batch_key=maintenance_key, owner_id=owner_id)
        await self.vaults[user].snapshot("定时记忆整理")
        self.store.memory.finish_schedule(user, plan, owner_id)
        return 0

    async def run(self, owner_id: str) -> None:
        await self._loop.run(partial(self._next_check, owner_id=owner_id))
