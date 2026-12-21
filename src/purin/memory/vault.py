"""A user-scoped Markdown vault with atomic writes, audit and shared mutation locks."""

import asyncio
import hashlib
import json
import os
import re
import stat
import tempfile
import threading
from bisect import bisect_left
from collections.abc import Callable, Iterator, Sequence
from contextlib import nullcontext
from dataclasses import replace
from datetime import UTC, date, datetime
from importlib.resources import files
from pathlib import Path, PurePosixPath, PureWindowsPath
from time import monotonic
from typing import Literal, Protocol
from uuid import uuid4
from weakref import WeakKeyDictionary, WeakValueDictionary
from zoneinfo import ZoneInfo

from purin.memory.audit import audit_entry
from purin.memory.frontmatter import MemoryMetadata, parse_frontmatter
from purin.memory.regex_search import RegexMatcher
from purin.memory.security import (
    AREAS,
    CURRENT_PATH,
    MAX_BLACKBOARD_BYTES,
    MAX_FILE_BYTES,
    SNAPSHOT_AREAS,
    SUPPORT_PLAN_PATH,
    MemoryActor,
    MemoryContentError,
    check_write_permission,
    contains_secret,
    validate_content,
)

_locks: WeakKeyDictionary[asyncio.AbstractEventLoop, WeakValueDictionary[str, asyncio.Lock]] = (
    WeakKeyDictionary()
)
_thread_locks: dict[str, threading.RLock] = {}
_thread_registry_lock = threading.Lock()
_READ_BYTES = 32 * 1024
_SEARCH_SECONDS = 5.0
_DEFAULT_TEMPLATE_PATHS = ("agent-character/character.md", "about-user/profile.md")

type FileStamp = tuple[int, int, int, int, int]


def _stamp(info: os.stat_result) -> FileStamp:
    return info.st_mtime_ns, info.st_size, info.st_ctime_ns, info.st_dev, info.st_ino


class MemoryConflictError(ValueError):
    """A conditional write observed a newer document version."""


def content_hash(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()[:16]


_FRONTMATTER_BLOCK_RE = re.compile(r"\A(\ufeff?---\r?\n)([\s\S]*?)(\r?\n---(?:\r?\n|\Z))")
_UPDATED_AT_LINE_RE = re.compile(
    r"(?m)^updated_at:[ \t]*[\"']?\d{4}-\d{2}-\d{2}[\"']?[ \t]*(?=\r?$)"
)


def _refresh_updated_at(text: str, today: date) -> str:
    match = _FRONTMATTER_BLOCK_RE.match(text)
    if match is None or not _UPDATED_AT_LINE_RE.search(match.group(2)):
        return text
    try:
        parse_frontmatter(text, path="note/check.md", modified=today)
    except ValueError:
        return text
    header = _UPDATED_AT_LINE_RE.sub(f"updated_at: {today.isoformat()}", match.group(2), count=1)
    return match.group(1) + header + match.group(3) + text[match.end() :]


def apply_edits(original: str, edits: Sequence[tuple[str, str]]) -> str:
    """Apply unique, non-overlapping replacements against one document snapshot."""
    if not edits:
        raise ValueError("edit requires at least one replacement")
    normalized = original.replace("\r\n", "\n")
    removed = [match.start() - index for index, match in enumerate(re.finditer("\r\n", original))]
    first_newline = re.search(r"\r?\n", original)
    newline = first_newline.group() if first_newline else "\n"
    matches: list[tuple[int, int, str]] = []
    for index, (old_raw, new_raw) in enumerate(edits, 1):
        old = old_raw.replace("\r\n", "\n")
        if not old:
            raise ValueError(f"Edit {index}: old_text must not be empty")
        start = normalized.find(old)
        if start == -1:
            raise ValueError(f"Edit {index}: old_text was not found in the file")
        if normalized.find(old, start + 1) != -1:
            raise ValueError(f"Edit {index}: old_text must match exactly once; add more context")
        replacement = new_raw.replace("\r\n", "\n").replace("\n", newline)
        matches.append((start, start + len(old), replacement))
    matches.sort()
    for previous, following in zip(matches, matches[1:], strict=False):
        if following[0] < previous[1]:
            raise ValueError("Edits overlap in the file; combine them into one edit")
    pieces: list[str] = []
    cursor = 0
    for start, end, replacement in matches:
        original_start = start + bisect_left(removed, start)
        original_end = end + bisect_left(removed, end)
        pieces.extend((original[cursor:original_start], replacement))
        cursor = original_end
    pieces.append(original[cursor:])
    updated = "".join(pieces)
    if updated == original:
        raise ValueError("Edits would not change the file")
    return updated


def _search_remaining(deadline: float) -> float:
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise ValueError("Memory search exceeded its 5 second time limit; narrow the scope")
    return remaining


def _is_link(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _atomic_write(path: Path, data: bytes, *, overwrite: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    mode = stat.S_IMODE(path.stat().st_mode) if overwrite and path.exists() else 0o600
    fd, name = tempfile.mkstemp(prefix=".memory-", dir=path.parent)
    staged = Path(name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        staged.chmod(mode)
        if overwrite:
            os.replace(staged, path)
        elif os.name == "nt":
            os.rename(staged, path)
        else:
            # A POSIX rename can replace an existing destination.
            os.link(staged, path)
    finally:
        staged.unlink(missing_ok=True)


async def _settled_io[T](operation: Callable[[], T]) -> T:
    task = asyncio.create_task(asyncio.to_thread(operation))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not task.cancelled():
            task.exception()
        raise


class MemorySearcher(Protocol):
    def search(
        self,
        vault: "MemoryVault",
        query: str,
        *,
        scope: str,
        regex: bool,
        include_archived: bool,
        max_results: int,
        context_lines: int,
    ) -> list[dict[str, object]]: ...


class TextMemorySearcher:
    def search(
        self,
        vault: "MemoryVault",
        query: str,
        *,
        scope: str,
        regex: bool,
        include_archived: bool,
        max_results: int,
        context_lines: int,
    ) -> list[dict[str, object]]:
        if scope not in {"all", *AREAS}:
            raise ValueError("Invalid search scope")
        if not 1 <= len(query) <= 200 or not 1 <= max_results <= 50:
            raise ValueError("Invalid search query or result limit")
        if not 0 <= context_lines <= 5:
            raise ValueError("Invalid search context limit")
        deadline = monotonic() + _SEARCH_SECONDS
        results: list[dict[str, object]] = []
        today = datetime.now(vault.zone).date()
        with RegexMatcher(query) if regex else nullcontext() as matcher:
            files = vault.list_files(
                "" if scope == "all" else scope, max_depth=5, _deadline=deadline
            )
            _search_remaining(deadline)
            for item in files:
                _search_remaining(deadline)
                if item["is_dir"]:
                    continue
                path = str(item["path"])
                try:
                    text = vault.read_text(path)
                except (OSError, ValueError, UnicodeError):
                    continue
                if not include_archived and not path.startswith("log/"):
                    metadata = vault.metadata(path, text)
                    if metadata.status == "archived" or metadata.expired(today):
                        continue
                lines = text.splitlines()
                remaining = _search_remaining(deadline)
                matches = (
                    matcher.matches(
                        text, max_results - len(results), timeout_seconds=remaining
                    )
                    if matcher is not None
                    else [
                        number
                        for number, line in enumerate(lines)
                        if query.casefold() in line.casefold()
                    ]
                )
                _search_remaining(deadline)
                for number in matches:
                    start = max(0, number - context_lines)
                    end = min(len(lines), number + context_lines + 1)
                    results.append(
                        {
                            "path": path,
                            "line": number + 1,
                            "start_line": start + 1,
                            "content": "\n".join(lines[start:end])[:4096],
                        }
                    )
                    if len(results) == max_results:
                        return results
        _search_remaining(deadline)
        return results


class MemoryVault:
    def __init__(
        self,
        root: Path,
        *,
        timezone: str = "Asia/Shanghai",
        git_snapshot_enabled: bool = False,
        searcher: MemorySearcher | None = None,
    ) -> None:
        self.root = root.absolute()
        self.zone = ZoneInfo(timezone)
        self.git_snapshot_enabled = git_snapshot_enabled
        self.searcher = searcher or TextMemorySearcher()
        self._key = os.path.normcase(str(self.root))
        self._index_cache: dict[str, tuple[FileStamp, MemoryMetadata]] = {}
        self._revision = 0
        self._migrated = False
        self.moved_files: dict[str, str] = {}
        self._legacy_archived: dict[str, str] = {}
        with _thread_registry_lock:
            self._thread_lock = _thread_locks.setdefault(self._key, threading.RLock())

    def _check_root(self) -> None:
        for part in (self.root, *self.root.parents):
            if _is_link(part):
                raise ValueError("Memory roots and ancestors must not be symlinks or junctions")
        if self.root.resolve() != self.root:
            raise ValueError("Memory root must be a canonical path")

    def initialize(self) -> None:
        with self._thread_lock:
            self._check_root()
            self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
            for area in (*AREAS, ".trash"):
                directory = self.root / area
                if _is_link(directory):
                    raise ValueError("Memory areas must not be symlinks or junctions")
                directory.mkdir(mode=0o700, exist_ok=True)
            if not self._migrated:
                self._migrate_workspaces()
                self._migrated = True

    def _migrate_workspaces(self) -> None:
        """Move legacy records once. Persist progress before removing an old name."""
        marker = self.root / ".workspaces-v1.json"
        if _is_link(marker):
            raise ValueError("Unsafe workspace migration marker")
        if marker.exists():
            saved = json.loads(marker.read_text(encoding="utf-8"))
            self.moved_files = saved["moved"]
            self._legacy_archived = saved["archived"]
            if saved["complete"]:
                return

        def checkpoint(*, complete: bool) -> None:
            state = {
                "complete": complete,
                "moved": self.moved_files,
                "archived": self._legacy_archived,
            }
            _atomic_write(marker, json.dumps(state, ensure_ascii=False).encode())

        # Plan every destination before the first rename. A restart enumerates only
        # remaining sources, never trusting paths from a journal to move arbitrary files.
        folders: list[Path] = []
        moves: list[tuple[str, Path]] = []
        reserved: set[Path] = set()
        for prefix in ("blackboard", "note/daily", "note/archive/daily"):
            root = self.resolve(prefix, directory=True)
            if not root.is_dir():
                continue
            folders.append(root)
            entries = sorted(self._walk(prefix, 5), key=lambda e: e[0] != "blackboard/shared.md")
            for old, info in entries:
                directory = stat.S_ISDIR(info.st_mode)
                source = self.resolve(old, directory=directory)
                if directory:
                    folders.append(source)
                    continue
                name = (
                    CURRENT_PATH if old == "blackboard/shared.md"
                    else "perception/" + old.partition("/")[2]
                )
                dest = self.resolve(name)
                parents = (p for p in dest.parents if p.is_relative_to(self.root))
                if any(p.is_file() or p in reserved for p in parents):
                    dest = self.resolve("perception/" + source.name)
                original = dest
                suffix = 1
                while dest.exists() or dest in reserved:
                    if os.name != "nt" and dest.is_file() and source.samefile(dest):
                        break  # interrupted POSIX link/unlink
                    suffix += 1
                    dest = original.with_stem(f"{original.stem}.migrated-{suffix}")
                new = dest.relative_to(self.root).as_posix()
                self.moved_files[old] = new
                if old.startswith("note/archive/"):
                    self._legacy_archived[new] = str(info.st_mtime_ns)
                reserved.add(dest)
                moves.append((old, source))
        if moves:
            checkpoint(complete=False)
        for old, source in moves:
            new = self.moved_files[old]
            dest = self.resolve(new)
            dest.parent.mkdir(parents=True, exist_ok=True)
            if os.name == "nt":
                source.rename(dest)  # Windows rename never replaces an existing file.
            else:
                if not dest.exists():
                    os.link(source, dest)
                if not source.samefile(dest):
                    raise FileExistsError(new)
                source.unlink()
            self._changed(old, new)
        for folder in reversed(folders):
            if folder.is_dir() and not any(folder.iterdir()):
                folder.rmdir()
        # Older releases inferred archived status from the path. Preserve that status
        # for those versions without rewriting hand-edited documents or reserving a name.
        if self.resolve("note/archive", directory=True).is_dir():
            for path, info in self._walk("note/archive", 5):
                if stat.S_ISREG(info.st_mode):
                    self._legacy_archived[path] = str(info.st_mtime_ns)
        checkpoint(complete=True)

    def initialize_templates(self) -> None:
        """Seed empty areas once, including for vaults created before templates existed."""
        with self._thread_lock:
            self._check_root()
            initialized = self.root / ".templates-initialized"
            if initialized.exists():
                return
            templates = files(__package__).joinpath("templates")
            for path in _DEFAULT_TEMPLATE_PATHS:
                area, name = path.split("/")
                if any(not item["is_dir"] for item in self.list_files(area, max_depth=5)):
                    continue
                target = self.resolve(area, directory=True) / name
                content = templates.joinpath(area, name).read_text(encoding="utf-8")
                try:
                    _atomic_write(target, content.encode("utf-8"), overwrite=False)
                    self._changed(path)
                except FileExistsError:
                    pass
            # Only record completion after all areas have been handled, so startup can retry.
            try:
                initialized.touch(mode=0o600, exist_ok=False)
            except FileExistsError:
                pass

    @staticmethod
    def _validate_path(path: str, directory: bool) -> list[str]:
        if (
            not path
            or "\\" in path
            or PureWindowsPath(path).drive
            or PurePosixPath(path).is_absolute()
            or any(ord(c) < 32 or ord(c) == 127 for c in path)
        ):
            raise ValueError("Expected a safe relative POSIX memory path")
        if directory:
            path = path.removesuffix("/")
        elif path.endswith("/"):
            raise ValueError("Memory file path must not end with '/'")
        parts = path.split("/")
        if any(not part for part in parts):
            raise ValueError("Memory path must not contain empty segments")
        if any(
            part.startswith(".") or ":" in part or part.endswith((" ", "."))
            for part in parts
        ):
            raise ValueError("Hidden files and path traversal are forbidden")
        if any(PureWindowsPath(part).is_reserved() for part in parts):
            raise ValueError("Reserved device names are forbidden")
        if len(parts) > (4 if directory else 5):
            raise ValueError("Memory paths may have at most three nested directories")
        return parts

    def resolve(self, path: str, *, directory: bool = False) -> Path:
        self._check_root()
        if path == "" and directory:
            return self.root
        parts = self._validate_path(path, directory)
        candidate = self.root.joinpath(*parts)
        current = self.root
        for part in parts:
            current /= part
            if _is_link(current):
                raise ValueError("Memory paths must not contain symlinks or junctions")
        if not candidate.is_relative_to(self.root) or not candidate.resolve().is_relative_to(
            self.root.resolve()
        ):
            raise ValueError("Memory path escapes its root")
        return candidate

    def read_text(self, path: str) -> str:
        with self._thread_lock:
            target = self.resolve(path)
            if not target.is_file():
                raise FileNotFoundError(path)
            limit = 8 * 1024 * 1024 if path.startswith("log/") else MAX_FILE_BYTES
            with target.open("rb") as source:
                raw = source.read(limit + 1)
            if len(raw) > limit:
                raise ValueError("Memory file exceeds its read limit")
            if b"\x00" in raw:
                raise ValueError("Memory file contains binary content")
            return raw.decode("utf-8-sig")

    def metadata(
        self, path: str, text: str | None = None, *, strict: bool = False
    ) -> MemoryMetadata:
        target = self.resolve(path)
        info = target.stat()
        content = self.read_text(path) if text is None else text
        return self._parse_metadata(path, content, info, strict=strict)

    def _parse_metadata(
        self, path: str, content: str, info: os.stat_result, *, strict: bool = False
    ) -> MemoryMetadata:
        modified = datetime.fromtimestamp(info.st_mtime, self.zone).date()
        try:
            meta = parse_frontmatter(content, path=path, modified=modified)
        except (ValueError, UnicodeError):
            if strict:
                raise
            # A hand-edited malformed header must not break the entire prompt or file browser.
            meta = MemoryMetadata(PurePosixPath(path).stem, "[Frontmatter 格式无效]", modified)
        if self._legacy_archived.get(path) == str(info.st_mtime_ns):
            return replace(meta, status="archived")
        return meta

    @property
    def revision(self) -> int:
        """Successful in-process mutations are visible without taking the vault I/O lock."""
        return self._revision

    def _changed(self, path: str, new_path: str | None = None) -> None:
        self._index_cache.pop(path, None)
        if new_path:
            self._index_cache.pop(new_path, None)
        if not path.startswith("log/") or (new_path and not new_path.startswith("log/")):
            self._revision += 1

    def _walk(
        self, path: str, depth: int, *, deadline: float | None = None, skip_logs: bool = False,
    ) -> Iterator[tuple[str, os.stat_result]]:
        """Stat only. Validate each directory before descent and resolve again on content reads."""
        parent = self.resolve(path, directory=True)
        path = path.removesuffix("/")
        if not parent.exists():
            return
        if not parent.is_dir():
            raise ValueError("list path must be a directory")
        with os.scandir(parent) as entries:
            children = sorted(entries, key=lambda e: e.name)
        for child in children:
            if deadline is not None:
                _search_remaining(deadline)
            if child.name.startswith(".") or (skip_logs and not path and child.name == "log"):
                continue
            relative = f"{path}/{child.name}" if path else child.name
            try:
                if child.is_symlink() or child.is_junction():
                    continue
                info = child.stat(follow_symlinks=False)
                directory = stat.S_ISDIR(info.st_mode)
                if not directory and not stat.S_ISREG(info.st_mode):
                    continue
                self._validate_path(relative, directory)
            except (ValueError, FileNotFoundError):
                continue
            yield relative, info
            if directory and depth > 1:
                yield from self._walk(relative, depth - 1, deadline=deadline, skip_logs=skip_logs)

    def file_stamps(self) -> dict[str, FileStamp]:
        """Cheap reconciliation for changes made outside the service, including removals."""
        with self._thread_lock:
            return {
                path: _stamp(info) for path, info in self._walk("", 5, skip_logs=True)
                if stat.S_ISREG(info.st_mode)
            }

    def _indexed_metadata(self, path: str, info: os.stat_result) -> MemoryMetadata:
        stamp = _stamp(info)
        cached = self._index_cache.get(path)
        if cached is not None and cached[0] == stamp:
            return cached[1]
        metadata = self._parse_metadata(path, self.read_text(path), info)
        self._index_cache[path] = stamp, metadata
        return metadata

    def note_metadata(self, *, include_archived: bool = False) -> list[tuple[str, MemoryMetadata]]:
        return self.index_metadata("note", include_archived=include_archived)

    def index_metadata(
        self, area: Literal["note", "perception"], *, include_archived: bool = False,
    ) -> list[tuple[str, MemoryMetadata]]:
        """Cache metadata per file. Scanning one workspace must not evict another's entries."""
        with self._thread_lock:
            files = dict(self._walk(area, 5))
            for removed in self._index_cache.keys() - files.keys():
                if removed.startswith(area + "/"):
                    del self._index_cache[removed]
        notes = []
        for path, info in files.items():
            if path == CURRENT_PATH or not stat.S_ISREG(info.st_mode):
                continue
            # Release the shared write lock between cold reads on large vaults.
            with self._thread_lock:
                try:
                    meta = self._indexed_metadata(path, info)
                    if include_archived or meta.status != "archived":
                        notes.append((path, meta))
                except (OSError, ValueError):
                    continue
        return notes

    def list_files(
        self,
        path: str = "",
        *,
        recursive: bool = True,
        max_depth: int = 3,
        _deadline: float | None = None,
    ) -> list[dict[str, object]]:
        if not 1 <= max_depth <= 5:
            raise ValueError("max_depth must be between 1 and 5")
        with self._thread_lock:
            result: list[dict[str, object]] = []
            depth = max_depth if recursive else 1
            for relative, info in self._walk(path, depth, deadline=_deadline):
                directory = stat.S_ISDIR(info.st_mode)
                item: dict[str, object] = {
                    "path": relative,
                    "is_dir": directory,
                    "bytes": 0 if directory else info.st_size,
                    "updated_at": datetime.fromtimestamp(info.st_mtime, self.zone).isoformat(),
                }
                if not directory and relative.startswith("note/"):
                    try:
                        metadata = self._indexed_metadata(relative, info)
                        item.update(title=metadata.title, summary=metadata.summary)
                    except (OSError, ValueError):
                        item.update(title=PurePosixPath(relative).stem, summary="[文件不可读]")
                result.append(item)
            return result

    def read(
        self,
        path: str,
        *,
        start_line: int = 1,
        start_column: int = 1,
        end_line: int | None = None,
    ) -> dict[str, object]:
        try:
            text = self.read_text(path)
        except FileNotFoundError:
            if path not in self.moved_files:
                raise
            path = self.moved_files[path]
            text = self.read_text(path)
        return self.read_lines(path, text, start_line, end_line, start_column)

    @staticmethod
    def read_lines(
        path: str, text: str, start_line: int, end_line: int | None, start_column: int,
    ) -> dict[str, object]:
        if start_line < 1 or start_column < 1 or (end_line is not None and end_line < start_line):
            raise ValueError("Invalid line range")
        lines = text.splitlines()
        if start_line > max(1, len(lines)):
            raise ValueError("start_line is beyond the end of the file")
        if start_column > 1 and (not lines or start_column > len(lines[start_line - 1])):
            raise ValueError("start_column is beyond the end of the starting line")
        limit = min(end_line if end_line is not None else len(lines), len(lines))
        parts: list[str] = []
        used = 0
        next_line: int | None = None
        next_column: int | None = None
        truncated_line: int | None = None
        for offset in range(start_line - 1, limit):
            column = start_column if offset + 1 == start_line else 1
            prefix = f"{offset + 1}: "
            line = lines[offset][column - 1:]
            rendered = f"{prefix}{line}\n"
            size = len(rendered.encode("utf-8"))
            if used + size > _READ_BYTES:
                if not parts:
                    shown = line.encode("utf-8")[:_READ_BYTES - len(prefix)].decode(
                        "utf-8", errors="ignore"
                    )
                    parts.append(prefix + shown)
                    if len(shown) < len(line):
                        truncated_line = next_line = offset + 1
                        next_column = column + len(shown)
                    elif offset + 1 < limit:
                        next_line = offset + 2
                    break
                next_line = offset + 1
                break
            parts.append(rendered)
            used += size
        return {
            "path": path,
            "content": "".join(parts),
            "total_lines": len(lines),
            "start_line": start_line,
            "start_column": start_column,
            "end_line": limit,
            "content_hash": content_hash(text),
            "truncated": next_line is not None or truncated_line is not None,
            "next_line": next_line,
            "next_column": next_column,
            "truncated_line": truncated_line,
            "notice": (
                "该行尚未读完。请以 next_line、next_column 继续读取。"
                if truncated_line is not None
                else None
            ),
        }

    def search(
        self,
        query: str,
        *,
        scope: str = "all",
        regex: bool = False,
        include_archived: bool = True,
        max_results: int = 20,
        context_lines: int = 2,
    ) -> list[dict[str, object]]:
        with self._thread_lock:
            return self.searcher.search(
                self,
                query,
                scope=scope,
                regex=regex,
                include_archived=include_archived,
                max_results=max_results,
                context_lines=context_lines,
            )

    def _lock(self) -> asyncio.Lock:
        entries = _locks.setdefault(asyncio.get_running_loop(), WeakValueDictionary())
        lock = entries.get(self._key)
        if lock is None:
            lock = asyncio.Lock()
            entries[self._key] = lock
        return lock

    async def write(
        self,
        action: str,
        path: str,
        *,
        actor: MemoryActor,
        reason: str = "",
        channel: str = "conversation",
        allow_character_write: bool = False,
        expected_hash: str | None = None,
        content: str = "",
        old_text: str = "",
        new_text: str = "",
        edits: Sequence[tuple[str, str]] = (),
        position: str = "append",
        anchor: str | None = None,
        new_path: str | None = None,
    ) -> dict[str, object]:
        async with self._lock():
            return await _settled_io(
                lambda: self._write(
                    action,
                    path,
                    actor=actor,
                    reason=reason,
                    channel=channel,
                    allow_character_write=allow_character_write,
                    expected_hash=expected_hash,
                    content=content,
                    old_text=old_text,
                    new_text=new_text,
                    edits=edits,
                    position=position,
                    anchor=anchor,
                    new_path=new_path,
                )
            )

    def _write(
        self,
        action: str,
        path: str,
        *,
        actor: MemoryActor,
        reason: str = "",
        channel: str = "conversation",
        allow_character_write: bool = False,
        expected_hash: str | None = None,
        content: str = "",
        old_text: str = "",
        new_text: str = "",
        edits: Sequence[tuple[str, str]] = (),
        position: str = "append",
        anchor: str | None = None,
        new_path: str | None = None,
        _now: datetime | None = None,
    ) -> dict[str, object]:
        with self._thread_lock:
            if action not in {
                "write",
                "edit",
                "create",
                "replace",
                "insert",
                "delete",
                "rename",
                "save",
            }:
                raise ValueError("Unknown memory write action")
            if len(reason.strip()) > 300 or contains_secret(reason):
                raise ValueError("reason must not exceed 300 characters or contain secrets")
            if any(ord(char) < 32 for char in channel) or len(channel) > 100:
                raise ValueError("Invalid memory channel")
            self.initialize()
            target = self.resolve(path)
            check_write_permission(
                path,
                actor=actor,
                channel=channel,
                action=action,
                allow_character_write=allow_character_write,
            )
            existed = target.exists()
            if existed and target.is_dir():
                raise IsADirectoryError(path)
            if action == "create" and existed:
                raise FileExistsError(path)
            if action not in {"create", "save", "write"} and not existed:
                raise FileNotFoundError(path)
            before = self.read_text(path) if existed else ""
            if expected_hash is not None and (not existed or content_hash(before) != expected_hash):
                raise MemoryConflictError("Memory file changed; read it again before writing")
            now = _now or datetime.now(self.zone)
            after = content
            destination: Path | None = None
            detail = ""
            if action == "edit":
                after = apply_edits(before, edits)
            elif action == "replace":
                if (
                    old_text
                    and before.find(old_text) >= 0
                    and before.find(old_text, before.find(old_text) + 1) < 0
                ):
                    after = before.replace(old_text, new_text, 1)
                else:
                    after = apply_edits(before, ((old_text, new_text),))
            elif action == "insert":
                after = self._insert(before, content, position, anchor)
            elif action in {"rename", "delete"}:
                if action == "rename":
                    if new_path is None:
                        raise ValueError("rename requires new_path")
                    destination = self.resolve(new_path)
                    check_write_permission(
                        new_path,
                        actor=actor,
                        channel=channel,
                        action=action,
                        allow_character_write=allow_character_write,
                    )
                    if destination.exists():
                        raise FileExistsError(new_path)
                    detail = f"目标：{new_path}"
                else:
                    trash = self.root / ".trash"
                    if _is_link(trash):
                        raise ValueError("Trash must not be a symlink or junction")
                    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
                    destination = trash / f"{stamp}__{uuid4().hex[:8]}__{path.replace('/', '__')}"
                    detail = f"备份：{destination.name}；标题：{self.metadata(path, before).title}"
                after = ""
            else:
                after = content
            if action not in {"delete", "rename"}:
                if actor == "perception_agent" and path == CURRENT_PATH:
                    from purin.events.runtime.perception_agent import format_blackboard_document

                    if "<!-- updated_at:" in after:
                        # Keep migrated metadata and custom fields when editing the body.
                        after = _refresh_updated_at(after, now.date())
                        after = re.sub(
                            r"(?m)^<!-- updated_at: [^>\n]+ -->",
                            f"<!-- updated_at: {now.isoformat()} -->",
                            after, count=1,
                        )
                    else:
                        after = format_blackboard_document(after, now=now, max_chars=4000)
                elif (
                    actor in {"memory_agent", "main_agent", "perception_agent", "support_agent"}
                    and channel not in {"daily_behavior", "support"}
                ):
                    after = _refresh_updated_at(after, now.date())
                validate_content(after)
                if (
                    path == CURRENT_PATH
                    and len(after.encode("utf-8")) > MAX_BLACKBOARD_BYTES
                ):
                    raise MemoryContentError("Current activity exceeds the 8 KiB limit")
            if actor in {"perception_agent", "support_agent"}:
                if destination is not None:
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(target, destination)
                else:
                    _atomic_write(target, after.encode("utf-8"), overwrite=action != "create")
                self._changed(path, new_path)
                return {
                    "path": new_path if action == "rename" else path,
                    "action": action,
                    "bytes": len((before if action == "rename" else after).encode("utf-8")),
                    "backup": destination.name if action == "delete" and destination else None,
                }
            log = self.resolve(f"log/{now:%Y-%m-%d}.md")
            entry = audit_entry(
                now=now,
                actor=actor,
                channel=channel,
                action=action,
                path=path,
                reason=reason,
                before=before,
                after=after,
                detail=detail,
            )
            if destination is not None:
                destination.parent.mkdir(parents=True, exist_ok=True)
                os.replace(target, destination)
            else:
                _atomic_write(target, after.encode("utf-8"))
            try:
                # The shared vault lock also serializes the daily audit across instances/loops.
                with log.open("ab") as output:
                    checkpoint = output.tell()
                    try:
                        output.write(entry.encode("utf-8"))
                        output.flush()
                        os.fsync(output.fileno())
                    except BaseException:
                        output.truncate(checkpoint)
                        raise
            except BaseException:
                if destination is not None:
                    os.replace(destination, target)
                elif existed:
                    _atomic_write(target, before.encode("utf-8"))
                else:
                    target.unlink(missing_ok=True)
                raise
            self._changed(path, new_path)
            return {
                "path": new_path if action == "rename" else path,
                "action": action,
                "bytes": len((before if action == "rename" else after).encode("utf-8")),
                "backup": destination.name if action == "delete" and destination else None,
            }

    @staticmethod
    def _insert(before: str, content: str, position: str, anchor: str | None) -> str:
        if not content:
            raise ValueError("insert content must not be empty")
        if position == "append":
            return before + content
        if position == "prepend":
            match = re.match(r"\A(?:\ufeff)?---\r?\n[\s\S]*?\r?\n---(?:\r?\n|$)", before)
            offset = match.end() if match else 0
        elif position in {"after_heading", "after_text"}:
            if not anchor:
                raise ValueError("This insertion position requires anchor")
            if position == "after_heading":
                matches = [
                    match
                    for match in re.finditer(r"(?m)^#{1,6}\s+.+$", before)
                    if match.group().strip() == anchor.strip()
                    or re.sub(r"^#{1,6}\s+", "", match.group()).strip() == anchor.strip()
                ]
                if len(matches) != 1:
                    raise ValueError("Heading anchor must match exactly once")
                offset = matches[0].end()
                if before[offset : offset + 1] == "\n":
                    offset += 1
            else:
                offset = before.find(anchor)
                if offset < 0 or before.find(anchor, offset + 1) >= 0:
                    raise ValueError("Text anchor must match exactly once")
                offset += len(anchor)
        else:
            raise ValueError("Invalid insertion position")
        return before[:offset] + content + before[offset:]

    def read_blackboard(self) -> tuple[str, datetime | None]:
        """读取当前动态 Markdown（perception/current.md）及其最后修改时间。"""
        return self.read_with_mtime(CURRENT_PATH)

    def read_with_mtime(self, path: str) -> tuple[str, datetime | None]:
        """在同一把锁下读取文件和修改时间，缺失时返回空快照。"""
        with self._thread_lock:
            target = self.resolve(path)
            if not target.is_file():
                return "", None
            modified = datetime.fromtimestamp(target.stat().st_mtime, self.zone)
            return self.read_text(path), modified

    async def write_perception_markdown(
        self,
        path: str,
        content: str,
        *,
        reason: str = "感知 Agent 自动更新",
        expected_hash: str | None = None,
        create_only: bool = False,
    ) -> dict[str, object]:
        return await self.write(
            "create" if create_only else "save",
            path,
            actor="perception_agent",
            channel="perception",
            reason=reason,
            content=content,
            expected_hash=expected_hash,
        )

    def initialize_support_plan(self) -> None:
        """Seed the shared plan without replacing existing work."""
        with self._thread_lock:
            target = self.resolve(SUPPORT_PLAN_PATH)
            if target.exists():
                return
            try:
                _atomic_write(target, "# 支援计划\n".encode(), overwrite=False)
            except FileExistsError:
                return
            self._changed(SUPPORT_PLAN_PATH)

    def retire_generated_activity(self) -> None:
        """Retire the program-generated profile when upgrading an existing vault."""
        with self._thread_lock:
            path = self.resolve("about-user/activity.md")
            if not path.is_file():
                return
            with path.open("rb") as source:
                prefix = source.read(128).replace(b"\r\n", b"\n")
            if prefix.startswith("## 常用时间段\n- 统计时区：".encode()):
                trash = self.root / ".trash"
                if _is_link(trash):
                    raise ValueError("Trash must not be a symlink or junction")
                path.rename(trash / f"{uuid4().hex}__about-user__activity.md")
                self._changed("about-user/activity.md")

    async def snapshot(self, reason: str) -> None:
        """Opt-in local snapshots only; never operate on an ancestor repository or push."""
        if not self.git_snapshot_enabled:
            return
        async with self._lock():
            self.initialize()
            git_dir = self.root / ".git"
            if _is_link(git_dir) or (git_dir.exists() and not git_dir.is_dir()):
                raise ValueError("Snapshots require a local .git directory")

            async def git(*arguments: str) -> str:
                env = {
                    key: value for key, value in os.environ.items() if not key.startswith("GIT_")
                }
                process = await asyncio.create_subprocess_exec(
                    "git",
                    "-C",
                    str(self.root),
                    "-c",
                    "core.hooksPath=" + str(git_dir / "no-hooks"),
                    "-c",
                    "user.name=Purin",
                    "-c",
                    "user.email=memory@localhost",
                    "-c",
                    "commit.gpgSign=false",
                    *arguments,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=env,
                )
                try:
                    async with asyncio.timeout(30):
                        output, _ = await process.communicate()
                except BaseException:
                    process.kill()
                    await process.wait()
                    raise
                if process.returncode:
                    raise RuntimeError("Local memory snapshot failed")
                return output.decode("utf-8", errors="replace")

            if not git_dir.exists():
                await git("init")
            top = (await git("rev-parse", "--show-toplevel")).strip()
            matches_root = await asyncio.to_thread(
                lambda: Path(top).resolve() == self.root.resolve()
            )
            if not matches_root:
                raise ValueError("Snapshot repository must match the memory root")
            await git("add", "-A", "--", *SNAPSHOT_AREAS)
            if (await git("diff", "--cached", "--name-only")).strip():
                await git("commit", "-m", "Memory snapshot: " + " ".join(reason.split())[:160])
