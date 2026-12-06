"""Select a background tool's conversation when its input spans several conversations."""

from collections.abc import Callable, Mapping
from typing import Any

from pydantic import Field, JsonValue, create_model

from purin.agent import Tool, ToolContext, ToolResult


def select_conversation(
    tool: Tool[Any],
    conversations: tuple[str, ...],
    tools_for: Callable[[str | None], Mapping[str, Tool[Any]]],
    *,
    account_access: bool,
) -> Tool[Any]:
    description = "选择本次操作的会话。"
    choices: list[JsonValue] = list(conversations)
    if account_access:
        description += "省略时只访问账号级资源。"
        choices.append(None)
    field = (
        Field(default=None, description=description, json_schema_extra={"enum": choices})
        if account_access else Field(description=description, json_schema_extra={"enum": choices})
    )
    parameters = create_model(
        f"Scoped{tool.parameters.__name__}",
        __base__=tool.parameters,
        conversation_id=(str | None if account_access else str, field),
    )

    async def execute(args: Any, context: ToolContext) -> ToolResult:
        target = args.conversation_id
        if target not in choices:
            return context.error("请选择本账号的有效会话。")
        return await tools_for(target)[tool.name].execute(args, context)

    return Tool(tool.name, tool.description, parameters, execute)
