"""Batch exact text replacements inside a user's memory vault."""

import json
from collections.abc import Callable
from typing import TYPE_CHECKING

from purin.agent import Tool, ToolContext, ToolResult

from .parameters import MemoryEditInput

if TYPE_CHECKING:
    from purin.memory.security import MemoryActor
    from purin.memory.vault import MemoryVault


def create_memory_edit_tool(
    vault: "MemoryVault",
    *,
    actor: "MemoryActor",
    channel: str = "conversation",
    allow_character_write: bool | Callable[[], bool] = False,
) -> Tool[MemoryEditInput]:
    async def edit(arguments: MemoryEditInput, context: ToolContext) -> ToolResult:
        del context
        try:
            character_authorized = (
                allow_character_write()
                if callable(allow_character_write)
                else allow_character_write
            )
            result = await vault.write(
                "edit",
                arguments.path,
                actor=actor,
                reason=arguments.reason,
                channel=channel,
                allow_character_write=character_authorized,
                edits=tuple((item.old_text, item.new_text) for item in arguments.edits),
            )
            return ToolResult(json.dumps(result, ensure_ascii=False))
        except (OSError, ValueError) as exc:
            return ToolResult(f"{type(exc).__name__}: {exc}", is_error=True)

    return Tool(
        "memory_edit",
        "Edit an existing file strictly inside the user's memory directory with one or more "
        "non-overlapping exact text replacements in a single call. Each edits[].old_text must "
        "match uniquely in the current file. Frontmatter updated_at refreshes automatically. "
        "Never store passwords, tokens, verification codes, or card numbers.",
        MemoryEditInput,
        edit,
    )
