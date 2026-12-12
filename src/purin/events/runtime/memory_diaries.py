"""Frozen diary inputs for one scheduled run, and idempotent review bookkeeping."""

import asyncio
import json
import logging
import re
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from datetime import date, timedelta
from pathlib import PurePosixPath

from pydantic import BaseModel, ConfigDict, Field

from purin.agent import Tool, ToolContext, ToolResult
from purin.memory import MemoryConflictError, MemoryVault, content_hash
from purin.memory.frontmatter import (
    MemoryMetadata,
    daily_reference,
    parse_frontmatter,
    serialize_frontmatter,
    split_frontmatter,
)
from purin.memory.security import MAX_FILE_BYTES

logger = logging.getLogger(__name__)


class DiaryPage(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    path: str
    page: int = Field(ge=1)


def _diary_day(stem: str) -> date:
    day = re.sub(r"\.part-[0-9]{4,}\Z", "", stem)
    parsed = date.fromisoformat(day)
    if parsed.isoformat() != day:
        raise ValueError("Expected an ISO calendar date")
    return parsed


def _reviewed(meta: MemoryMetadata, body: str, today: date, archive: bool) -> str:
    updated = replace(
        meta,
        status="archived" if archive else meta.status,
        review_at=None,
        reviewed_hash=None,
        updated_at=today,
    )
    digest = content_hash(serialize_frontmatter(updated, body))
    return serialize_frontmatter(replace(updated, reviewed_hash=digest), body)


@dataclass(frozen=True)
class DiaryMark:
    path: str
    original: str
    reviewed: str
    archive: bool


@dataclass
class DiaryReview:
    evidence: str
    manifest: str
    pages: dict[str, tuple[str, ...]]
    unread: set[tuple[str, int]]

    def require_read(self) -> None:
        if self.unread:
            raise RuntimeError("Diary review ended before all required pages were read")

    def tool(self) -> Tool[DiaryPage]:
        async def read(arguments: DiaryPage, context: ToolContext) -> ToolResult:
            pages = self.pages.get(arguments.path, ())
            if arguments.page > len(pages):
                return ToolResult("本次维护没有这份日记或页码。", is_error=True)
            content = json.dumps(
                {
                    "path": arguments.path,
                    "page": arguments.page,
                    "pages": len(pages),
                    "text": pages[arguments.page - 1],
                },
                ensure_ascii=False,
            )
            if context.result_fits is not None and not context.result_fits(content):
                return context.error("本页无法放入当前模型上下文。", "页面过长")
            self.unread.discard((arguments.path, arguments.page))
            return ToolResult(content)

        return Tool(
            "memory_diary_page", "读取本次维护日记快照中的一页，页码从 1 开始。", DiaryPage, read
        )


def collect_diaries(vault: MemoryVault, today: date, active_days: int, budget: int) -> DiaryReview:
    cutoff = today - timedelta(days=active_days)
    manifest: list[DiaryMark] = []
    evidence = ["执行计划中的记忆整理。"]
    remaining = budget
    pages: dict[str, tuple[str, ...]] = {}
    for item in vault.list_files("note/daily", recursive=False):
        if item["is_dir"]:
            continue
        path = str(item["path"])
        stem = PurePosixPath(path).stem
        try:
            day = _diary_day(stem)
        except ValueError:
            continue
        if day >= today:
            continue
        try:
            source = vault.read_text(path)
            meta = parse_frontmatter(source, path=path, modified=day)
            _, body = split_frontmatter(source)
        except FileNotFoundError:
            continue
        except ValueError as exc:
            logger.warning("跳过无法读取的行为档案 %s (%s)", path, type(exc).__name__)
            continue
        archive = day <= cutoff
        review = meta.review_at is not None and meta.review_at <= today
        if not (review or archive):
            continue
        final = _reviewed(meta, body, today, archive)
        manifest.append(DiaryMark(path, content_hash(source), content_hash(final), archive))
        clean = serialize_frontmatter(replace(meta, reviewed_hash=None), body)
        if not review and meta.reviewed_hash == content_hash(clean):
            continue
        text = daily_reference(source)
        inline = f"行为记录文件：{path}\n{text}"
        if len(inline) <= remaining:
            evidence.append(inline)
            remaining -= len(inline) + 2
        else:
            size = min(budget, 16_000)
            pages[path] = tuple(text[i : i + size] for i in range(0, len(text), size)) or ("",)
            evidence.append(
                json.dumps({"path": path, "pages": len(pages[path])}, ensure_ascii=False)
            )
    if pages:
        evidence.append("用 memory_diary_page 逐页读取上列分页日记，然后在本次维护中一并整理。")
    return DiaryReview(
        "\n\n".join(evidence),
        json.dumps({"date": today.isoformat(), "files": [asdict(mark) for mark in manifest]}),
        pages,
        {(path, i) for path, content in pages.items() for i in range(1, len(content) + 1)},
    )


async def apply_diary_marks(
    vault: MemoryVault, manifest: str, require_owner: Callable[[], None]
) -> None:
    data = json.loads(manifest)
    today = date.fromisoformat(data["date"])
    for row in data["files"]:
        mark = DiaryMark(**row)
        stem = PurePosixPath(mark.path).stem
        try:
            require_owner()
            source = await asyncio.to_thread(vault.read_text, mark.path)
            digest = content_hash(source)
            if digest == mark.original and digest != mark.reviewed:
                meta = parse_frontmatter(source, path=mark.path, modified=_diary_day(stem))
                _, body = split_frontmatter(source)
                updated = _reviewed(meta, body, today, mark.archive)
                if len(updated.encode("utf-8")) > MAX_FILE_BYTES:
                    # Legacy volumes can lack space even for the review metadata.
                    # Preserve every entry and archive the exact reviewed source.
                    logger.warning("日记已满，保留原文并跳过复盘标记 %s", mark.path)
                    mark = replace(mark, reviewed=digest)
                else:
                    await vault.write(
                        "replace" if source else "insert",
                        mark.path,
                        actor="memory_agent",
                        channel="daily_behavior",
                        reason=f"完成 {stem} 日记复盘",
                        old_text=source,
                        new_text=updated,
                        content=updated,
                        expected_hash=digest,
                    )
            elif digest != mark.reviewed:
                continue
            if mark.archive:
                revision = 1
                while True:
                    require_owner()
                    name = stem if revision == 1 else f"{stem}-{revision}"
                    try:
                        await vault.write(
                            "rename",
                            mark.path,
                            new_path=f"note/archive/daily/{name}.md",
                            actor="memory_agent",
                            channel="daily_behavior",
                            reason=f"归档日记 {stem}",
                            expected_hash=mark.reviewed,
                        )
                        break
                    except FileExistsError:
                        revision += 1
        except (FileNotFoundError, MemoryConflictError):
            # A newer diary or an already completed move does not belong to this review.
            continue
