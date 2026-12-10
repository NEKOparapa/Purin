"""Create, overwrite, move or soft-delete files inside a user's memory vault."""

import json
from collections.abc import Callable
from typing import TYPE_CHECKING

from purin.agent import Tool, ToolContext, ToolResult

from .parameters import MemoryWriteInput

if TYPE_CHECKING:
    from purin.memory.security import MemoryActor
    from purin.memory.vault import MemoryVault


def create_memory_write_tool(
    vault: "MemoryVault",
    *,
    actor: "MemoryActor",
    channel: str = "conversation",
    allow_character_write: bool | Callable[[], bool] = False,
) -> Tool[MemoryWriteInput]:
    async def write(arguments: MemoryWriteInput, context: ToolContext) -> ToolResult:
        del context
        try:
            character_authorized = (
                allow_character_write()
                if callable(allow_character_write)
                else allow_character_write
            )
            result = await vault.write(
                arguments.action,
                arguments.path,
                actor=actor,
                reason=arguments.reason,
                channel=channel,
                allow_character_write=character_authorized,
                content=arguments.content or "",
                new_path=arguments.new_path,
            )
            return ToolResult(json.dumps(result, ensure_ascii=False))
        except (OSError, ValueError) as exc:
            return ToolResult(f"{type(exc).__name__}: {exc}", is_error=True)

    return Tool(
        "memory_write",
        "Create or overwrite a file strictly inside the user's memory directory (use memory_edit "
        "for targeted edits to existing files). Also supports action='rename' (with new_path) to "
        "move/archive a file and action='delete' to soft-delete it. Frontmatter updated_at "
        "refreshes automatically. Never store passwords, tokens, OTPs, or card numbers.",
        MemoryWriteInput,
        write,
    )
