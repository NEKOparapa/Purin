"""Collect a scheduled run's edits against explicitly read versions of vault files."""

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path

from purin.agent import Tool, ToolContext, ToolResult
from purin.memory.security import check_write_permission, contains_secret, validate_content
from purin.memory.vault import MaintenanceEdit, MemoryConflictError, MemoryVault, content_hash

from .parameters import (
    CreateMemory,
    DeleteMemory,
    InsertMemory,
    MemoryReadInput,
    MemoryWriteInput,
    ReadMemory,
    RenameMemory,
    ReplaceMemory,
)
from .read import create_memory_read_tool

type Cursor = tuple[int, int]


@dataclass
class ReadCoverage:
    version: str
    end: Cursor
    spans: list[tuple[Cursor, Cursor]] = field(default_factory=list)

    def include(self, start: Cursor, end: Cursor) -> None:
        spans = sorted([*self.spans, (start, end)])
        self.spans = []
        for left, right in spans:
            if self.spans and self.spans[-1][1] >= left:
                prev_left, prev_right = self.spans[-1]
                self.spans[-1] = (prev_left, max(prev_right, right))
            else:
                self.spans.append((left, right))

    def complete(self) -> bool:
        return self.spans == [((1, 1), self.end)]


class MaintenanceEdits:
    def __init__(self, vault: MemoryVault) -> None:
        self.vault = vault
        self.reads: dict[Path, ReadCoverage] = {}
        self.edits: dict[Path, MaintenanceEdit] = {}

    def _current(self, path: str) -> MaintenanceEdit | None:
        target = self.vault.resolve(path)
        for source, edit in self.edits.items():
            if target == self.vault.resolve(edit.final_path) and edit.after is not None:
                return edit
            if target == source:
                raise FileNotFoundError(f"{path} is already staged for removal")
        return None

    def _read(self, arg: ReadMemory) -> dict[str, object]:
        edit = self._current(arg.path)
        if edit and edit.after is not None:
            return self.vault.read_lines(
                arg.path, edit.after, arg.start_line, arg.end_line, arg.start_column
            )
        return self.vault.read(
            arg.path,
            start_line=arg.start_line,
            start_column=arg.start_column,
            end_line=arg.end_line,
        )

    def _remember(self, arg: ReadMemory, page: dict[str, object]) -> None:
        key = self.vault.resolve(arg.path)
        version, total = str(page["content_sha256"]), int(str(page["total_lines"]))
        coverage = self.reads.get(key)
        if coverage is None or coverage.version != version:
            coverage = self.reads[key] = ReadCoverage(version, (total + 1, 1))
        next_line = page["next_line"] or min(arg.end_line or total, total) + 1
        coverage.include(
            (arg.start_line, arg.start_column),
            (int(str(next_line)), int(str(page["next_column"] or 1))),
        )

    def _prepare(self, args: MemoryWriteInput) -> MaintenanceEdit:
        arg = args.root
        for path in (arg.path, arg.new_path) if isinstance(arg, RenameMemory) else (arg.path,):
            check_write_permission(
                path,
                actor="memory_agent",
                channel="maintenance",
                action=arg.action,
                allow_character_write=False,
            )
        if len(arg.reason.strip()) < 2 or contains_secret(arg.reason):
            raise ValueError("A non-secret reason of at least two characters is required")
        target = self.vault.resolve(arg.path)
        edit = self._current(arg.path)
        if isinstance(arg, CreateMemory):
            if edit or target.exists():
                raise FileExistsError(arg.path)
            if arg.expected_hash is not None:
                raise MemoryConflictError("A new file has no existing version")
            validate_content(arg.content)
            return MaintenanceEdit(arg.path, None, arg.path, arg.content, arg.reason)
        if edit is None:
            before = self.vault.read_text(arg.path)
            read = self.reads.get(target)
            if not read or read.version != content_hash(before) or not read.complete():
                raise MemoryConflictError(
                    "Read all pages of the current file with memory_read before editing"
                )
            edit = MaintenanceEdit(arg.path, before, arg.path, before, "")
        current = edit.after
        assert current is not None
        if arg.expected_hash is not None and arg.expected_hash not in {
            content_hash(current),
            content_hash(edit.before) if edit.before is not None else None,
        }:
            raise MemoryConflictError("The supplied version does not match the document")
        reason = "；".join(dict.fromkeys(filter(None, (edit.reason, arg.reason))))[:300]
        if isinstance(arg, DeleteMemory):
            return replace(edit, after=None, reason=reason)
        if isinstance(arg, RenameMemory):
            if self._current(arg.new_path) or self.vault.resolve(arg.new_path).exists():
                raise FileExistsError(arg.new_path)
            return replace(edit, final_path=arg.new_path, reason=reason)
        if isinstance(arg, ReplaceMemory):
            start = current.find(arg.old_text)
            if start < 0 or current.find(arg.old_text, start + 1) >= 0:
                raise ValueError("old_text must match exactly once")
            after = current.replace(arg.old_text, arg.new_text, 1)
        else:
            assert isinstance(arg, InsertMemory)
            after = self.vault._insert(current, arg.content, arg.position, arg.anchor)
        validate_content(after)
        return replace(edit, after=after, reason=reason)

    def tools(self) -> tuple[Tool[MemoryReadInput], Tool[MemoryWriteInput]]:
        base = create_memory_read_tool(self.vault)

        async def read(args: MemoryReadInput, ctx: ToolContext) -> ToolResult:
            arg = args.root
            if not isinstance(arg, ReadMemory):
                return await base.execute(args, ctx)
            try:
                page = await asyncio.to_thread(self._read, arg)
                receipt = json.dumps(page, ensure_ascii=False)
                if ctx.result_fits is not None and not ctx.result_fits(receipt):
                    return ctx.error(
                        "Read a smaller range with end_line so the entire receipt fits."
                    )
                self._remember(arg, page)
                return ToolResult(receipt)
            except (OSError, ValueError) as exc:
                return ToolResult(f"{type(exc).__name__}: {exc}", is_error=True)

        async def write(args: MemoryWriteInput, ctx: ToolContext) -> ToolResult:
            try:
                edit = await asyncio.to_thread(self._prepare, args)
                receipt = json.dumps(
                    {
                        "path": edit.final_path,
                        "action": args.root.action,
                        "staged": True,
                        "content_sha256": content_hash(edit.after)
                        if edit.after is not None
                        else None,
                    },
                    ensure_ascii=False,
                )
                if ctx.result_fits is not None and not ctx.result_fits(receipt):
                    return ctx.error("Staging receipt exceeds available context.")
                self.edits[self.vault.resolve(edit.path)] = edit
                return ToolResult(receipt)
            except (OSError, ValueError) as exc:
                return ToolResult(f"{type(exc).__name__}: {exc}", is_error=True)

        return (
            replace(base, execute=read),
            Tool(
                "memory_write",
                "Stage a create, unique replacement, insertion, rename or soft deletion. "
                "Read all pages of existing targets first. Edits to a path combine into one commit "
                "at completion. Reads see staged content; list and search see stored files.",
                MemoryWriteInput,
                write,
            ),
        )

    async def commit(self, validate: Callable[[], None] | None = None) -> None:
        changes = [
            edit
            for edit in self.edits.values()
            if edit.before != edit.after
            or (edit.after is not None and edit.path != edit.final_path)
        ]
        await self.vault.commit_maintenance(changes, validate=validate)
