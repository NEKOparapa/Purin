"""Asynchronous user questions bound to the current conversation."""

import json
from collections.abc import Callable

from purin.agent import Tool, ToolContext, ToolResult
from purin.agent.tools.devices.parameters import UserAskRequest
from purin.events.storage.sqlite import SQLiteStore


def user_ask_tool(
    store: SQLiteStore, user: str, conversation: str, reply_device_id: Callable[[], str | None]
) -> Tool[UserAskRequest]:
    async def execute(args: UserAskRequest, context: ToolContext) -> ToolResult:
        if not context.run_id:
            return context.error("提问需要已登记的 Agent 运行")
        if store.support.handoffs.pure(context.run_id):
            return context.error("请通过主会话回复提问")
        try:
            item = store.questions.create(
                user_id=user,
                conversation_id=conversation,
                run_id=context.run_id,
                call_id=context.call_id,
                title=args.title,
                question=args.question,
                options=args.options,
                multi_select=args.multi_select,
                allow_custom=args.allow_custom,
                reply_device_id=reply_device_id(),
            )
        except (ValueError, LookupError) as exc:
            return context.error(str(exc))
        return ToolResult(
            json.dumps(
                {
                    "id": item.id,
                    "status": item.status,
                    "title": item.title,
                    "options": item.options,
                    "multi_select": item.multi_select,
                    "allow_custom": item.allow_custom,
                    "message": "提问已发至本会话各设备，用户回答或忽略后会自动通知你。",
                },
                ensure_ascii=False,
            )
        )

    return Tool(
        "user_ask",
        "向本会话各设备发送异步提问，可提供选项、允许多选或自定义回答。"
        "立即返回提问 ID，任一设备回答或忽略后会自动通知你。",
        UserAskRequest,
        execute,
    )
