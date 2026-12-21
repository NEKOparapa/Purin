"""Discover daily records in arbitrary perception subdirectories and track full reads."""

import json
import re
from collections.abc import Iterable
from datetime import date, timedelta
from pathlib import PurePosixPath

from purin.agent import Message, ToolResultMessage
from purin.memory import MemoryVault, content_hash
from purin.memory.security import CURRENT_PATH


def _record_date(path: str) -> date | None:
    match = re.search(r"\d{4}-\d{2}-\d{2}", PurePosixPath(path).stem)
    if match:
        try:
            return date.fromisoformat(match[0])
        except ValueError:
            pass
    return None


def diary_version(path: str, digest: str) -> str:
    """Moving a record between folders preserves its review, even across restarts."""
    return f"{_record_date(path) or PurePosixPath(path).name}:{digest}"


def today_record(vault: MemoryVault, today: date) -> tuple[str, str]:
    """Reuse the agent's latest dated document, wherever it has been filed."""
    default = f"perception/{today}.md"
    matches = [
        item for item in vault.list_files("perception", max_depth=5)
        if not item["is_dir"] and _record_date(str(item["path"])) == today
    ]
    for item in sorted(matches, key=lambda row: str(row["updated_at"]), reverse=True):
        path = str(item["path"])
        try:
            text = vault.read_text(path)
            if vault.metadata(path, text).status != "archived":
                return path, text
        except (OSError, ValueError):
            continue
    return default, ""


def list_pending_diaries(
    vault: MemoryVault, today: date, active_days: int, reviewed: set[str] | None = None,
) -> str:
    """Point maintenance at unreviewed versions, without changing the source files."""
    cutoff = today - timedelta(days=active_days)
    entries: list[tuple[date, str]] = []
    for item in vault.list_files("perception", max_depth=5):
        path = str(item["path"])
        if item["is_dir"] or path == CURRENT_PATH:
            continue
        day = _record_date(path) or date.fromisoformat(str(item["updated_at"])[:10])
        if day >= today:
            continue
        try:
            text = vault.read_text(path)
            meta = vault.metadata(path, text)
        except (OSError, ValueError):
            continue
        if meta.status == "archived" or (
            reviewed and diary_version(path, content_hash(text)) in reviewed
        ):
            continue
        hint = "历史记录" if day <= cutoff else "近期记录"
        entries.append((day, f"- {day} · {hint} · {path}（{item['bytes']} B）"))
    if not entries:
        return "当前没有待复盘的日常记录。"
    return "请用 memory_read 逐份只读复盘，优先处理较早的记录。\n" + "\n".join(
        line for _, line in sorted(entries)[:50]
    )


def reviewed_versions(messages: Iterable[Message]) -> set[str]:
    """Only count unbroken sequences of successful pages for the same file version."""
    cursors: dict[tuple[str, str], tuple[int, int]] = {}
    completed: set[str] = set()
    for message in messages:
        if not isinstance(message, ToolResultMessage) or message.name != "memory_read":
            continue
        if message.is_error:
            continue
        try:
            page = json.loads(message.content)
        except ValueError:
            continue
        if not isinstance(page, dict) or "content_hash" not in page:
            continue
        path, digest = page["path"], page["content_hash"]
        if not path.startswith("perception/") or path == CURRENT_PATH:
            continue
        key = path, digest
        if (page["start_line"], page["start_column"]) != cursors.get(key, (1, 1)):
            continue
        if page["truncated"]:
            cursors[key] = page["next_line"], page["next_column"] or 1
        elif page["end_line"] >= page["total_lines"]:
            completed.add(diary_version(path, digest))
        else:
            cursors[key] = page["end_line"] + 1, 1
    return completed
