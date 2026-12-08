"""按相对时间窗或关键词检索已落盘的多端感知记录。"""

import json
from collections.abc import Callable

from pydantic import BaseModel, ConfigDict, Field

from purin.agent import Tool, ToolContext, ToolResult
from purin.events.storage.repositories.perception_agent import IndexedActivity
from purin.events.storage.sqlite import SQLiteStore


class PerceptionReadRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    minutes_ago: int | None = Field(
        default=60,
        ge=1,
        le=7 * 24 * 60,
        description="向前查询的分钟范围（默认最近 60 分钟；传 null 查询最近记录）。",
    )
    query: str | None = Field(
        default=None,
        min_length=1,
        max_length=120,
        description="可选关键词过滤（匹配应用名、窗口标题、输入文本、阅读进度或录音转写）。",
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=80,
        description="最多返回的记录条数。",
    )


def create_perception_read_tool(
    store: SQLiteStore,
    user_id: str,
    timezone: str,
    *,
    on_result: Callable[[str, tuple[IndexedActivity, ...]], None] | None = None,
) -> Tool[PerceptionReadRequest]:
    async def execute(args: PerceptionReadRequest, context: ToolContext) -> ToolResult:
        items = await store.perception_agent.search_activities(
            user_id,
            timezone=timezone,
            minutes_ago=args.minutes_ago,
            query=args.query,
            limit=args.limit,
        )
        payload = {
            "count": len(items),
            "items": [entry.line for entry in items],
        }
        result = ToolResult(json.dumps(payload, ensure_ascii=False))
        if on_result is not None:
            on_result(context.call_id, items)
        return result

    return Tool(
        "perception_read",
        "按时间窗或关键词只读检索用户多端原始感知细节（窗口停留、输入片段、手机使用、阅读进度、录音转写与截图识别）。"
        "整理资料时按需核实时间、来源或观察细节。查询范围为当前账号。",
        PerceptionReadRequest,
        execute,
    )
