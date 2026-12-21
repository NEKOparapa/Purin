"""Lightweight summary of daily behavior files for autonomous memory maintenance."""

import re
from datetime import date, timedelta
from pathlib import PurePosixPath

from purin.memory import MemoryVault


def _diary_day(stem: str) -> date:
    day = re.sub(r"\.part-[0-9]{4,}\Z", "", stem)
    parsed = date.fromisoformat(day)
    if parsed.isoformat() != day:
        raise ValueError("Expected an ISO calendar date")
    return parsed


def list_pending_diaries(vault: MemoryVault, today: date, active_days: int) -> str:
    """List past daily behavior logs so Memory Agent can read/archive them via memory_* tools."""
    cutoff = today - timedelta(days=active_days)
    lines = ["执行计划中的记忆整理。"]
    entries: list[str] = []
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
        hint = (
            "建议复盘并 rename 归档至 note/archive/daily/"
            if day <= cutoff
            else "近期活跃，可按需复盘提炼"
        )
        entries.append(f"- `{path}`（日期 {day}，{item['bytes']} B，{hint}）")
    if entries:
        lines.append(
            "待复盘的历史日常行为记录（请用 memory_read 按需读取，"
            "归档请用 memory_write 的 rename）："
        )
        lines.extend(entries)
    else:
        lines.append("当前 note/daily/ 下没有待归档的历史行为日记。")
    return "\n".join(lines)
