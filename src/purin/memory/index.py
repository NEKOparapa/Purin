"""Deterministic code-generated note discovery and a bounded prompt index."""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime

from purin.memory.frontmatter import MemoryMetadata
from purin.memory.security import redact
from purin.memory.vault import MemoryVault


@dataclass(frozen=True)
class MemoryIndexEntry:
    path: str
    metadata: MemoryMetadata

    @property
    def title(self) -> str:
        return self.metadata.title

    @property
    def summary(self) -> str:
        return self.metadata.summary

    @property
    def updated_at(self) -> date:
        return self.metadata.updated_at


def scan_index(vault: MemoryVault, *, today: date | None = None) -> tuple[MemoryIndexEntry, ...]:
    today = today or datetime.now(vault.zone).date()
    entries: list[MemoryIndexEntry] = []
    for path, metadata in vault.note_metadata():
        if metadata.status == "archived" or metadata.expired(today):
            continue
        entries.append(MemoryIndexEntry(path, metadata))
    return tuple(sorted(entries, key=lambda entry: entry.path))


def index_field(text: str, limit: int) -> str:
    return " ".join(redact(text).replace("`", "'").replace("|", "／").split())[:limit]


def format_index(
    entries: tuple[MemoryIndexEntry, ...],
    *,
    max_bytes: int = 12 * 1024,
    max_entries: int = 200,
) -> str:
    lines = {
        entry.path: (
            f"- `{entry.path}` | {index_field(entry.title, 120)} | "
            f"{index_field(entry.summary, 240)} (更新: {entry.updated_at})\n"
        )
        for entry in sorted(entries, key=lambda item: item.path)
    }
    newest = sorted(entries, key=lambda item: (-item.updated_at.toordinal(), item.path))
    return bounded_index(
        lines, label="笔记", max_bytes=max_bytes, max_entries=max_entries,
        priority=(entry.path for entry in newest),
    )


def bounded_index(
    lines: dict[str, str], *, label: str, max_bytes: int, max_entries: int,
    priority: Iterable[str] | None = None,
) -> str:
    """Fit complete entries by priority while preserving the caller's display order."""
    if max_bytes < 1 or max_entries < 1:
        raise ValueError("Index budgets must be positive")
    sizes = {path: len(line.encode()) for path, line in lines.items()}
    if len(lines) <= max_entries and sum(sizes.values()) <= max_bytes:
        return "".join(lines.values())

    def notice(count: int) -> str:
        return f'[已省略 {count} 条{label}，可用 memory_read(action="search") 查找。]\n'

    remaining = max_bytes - len(notice(len(lines)).encode())
    kept: set[str] = set()
    for path in priority if priority is not None else lines:
        if len(kept) >= max_entries:
            break
        if sizes[path] <= remaining:
            kept.add(path)
            remaining -= sizes[path]
    result = "".join(line for path, line in lines.items() if path in kept)
    result += notice(len(lines) - len(kept))
    return result.encode()[:max_bytes].decode(errors="ignore")
