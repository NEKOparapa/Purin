"""Capability-scoped support session using standard memory, schedule, and inbox primitives."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

from purin.agent import Tool, ToolContext, ToolResult
from purin.agent.tools.connectors.mcp import McpRequest
from purin.agent.tools.connectors.providers import RECEIPTS
from purin.agent.tools.conversation.schedule import create_schedule_tools
from purin.agent.tools.memory import create_memory_tools
from purin.agent.tools.user_inbox import create_user_inbox_tools
from purin.events.storage.repositories.support import SupportStore
from purin.memory.security import redact
from purin.memory.vault import MemoryVault


class SupportSession:
    def __init__(self, r: SupportStore, u: str, room: str, epoch: int):
        self.r = r
        self.u = u
        self.room = room
        self.epoch = epoch
        self.validate_run: Callable[[], None] | None = None
        self.replay_safe = True

    def check_current(self) -> None:
        if self.validate_run:
            self.validate_run()
        if not self.r.active(self.u) or self.r.state(self.u)["policy_epoch"] != self.epoch:
            raise ValueError("POLICY_CHANGED")

    def transaction(self, action: Callable[[], object], write: bool = False) -> object:
        if self.r.db.in_transaction:
            self.check_current()
            result = action()
        else:
            with self.r.store._transaction():
                self.check_current()
                result = action()
        if write:
            self.replay_safe = False
        return result

    def inbox_transaction(self, action: Callable[[], object], write: bool) -> object:
        return self.transaction(action, write)

    def host_tool(self, tool: Tool[Any]) -> Tool[Any]:
        async def execute(args: Any, ctx: ToolContext) -> ToolResult:
            self.check_current()
            # A command or file operation may have taken effect even if it times out.
            if tool.name != "read":
                self.replay_safe = False
            return await tool.execute(args, ctx)

        return Tool(tool.name, tool.description, tool.parameters, execute)

    def connector_tool(self, tool: Tool[McpRequest]) -> Tool[McpRequest]:
        async def execute(request: McpRequest, ctx: ToolContext) -> ToolResult:
            # A remote action can take effect even when its response never arrives.
            if request.action == "call" and request.provider != RECEIPTS.id:
                self.replay_safe = False
            return await tool.execute(request, ctx)

        return Tool(tool.name, tool.description, tool.parameters, execute)

    def memory_tools(self, vault: MemoryVault) -> tuple[Tool[Any], ...]:
        read_tool, write_tool, edit_tool = create_memory_tools(
            vault, actor="support_agent", channel="support"
        )

        def wrap(tool: Tool[Any], *, mutates: bool) -> Tool[Any]:
            async def execute(args: Any, ctx: ToolContext) -> ToolResult:
                try:
                    self.check_current()
                except (ValueError, LookupError) as exc:
                    return ctx.error(redact(str(exc)))
                result = await tool.execute(args, ctx)
                if mutates and not result.is_error:
                    self.replay_safe = False
                return result

            return Tool(tool.name, tool.description, tool.parameters, execute)

        return (
            wrap(read_tool, mutates=False),
            wrap(write_tool, mutates=True),
            wrap(edit_tool, mutates=True),
        )

    def tools(self, workspace: Path | None = None) -> tuple[Tool[Any], ...]:
        return (
            *create_user_inbox_tools(
                self.r.store,
                self.u,
                self.room,
                support_transaction=self.inbox_transaction,
                workspace=workspace,
            ),
            *create_schedule_tools(self.r.store, self.room, self.r.zone.key, support=self),
        )
