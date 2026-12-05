"""按相对时间窗或关键词检索已落盘的多端感知与切片记录。"""

import json

from pydantic import BaseModel, ConfigDict, Field

from purin.agent import Tool, ToolContext, ToolResult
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
        description="可选关键词过滤（匹配应用名、窗口标题、输入文本或切片摘要）。",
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
) -> Tool[PerceptionReadRequest]:
    async def execute(args: PerceptionReadRequest, _context: ToolContext) -> ToolResult:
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
        return ToolResult(json.dumps(payload, ensure_ascii=False))

    return Tool(
        "perception_read",
        "按时间窗或关键词只读检索用户多端原始感知与切片细节（窗口停留、输入片段、手机使用、语音/截图切片）。"
        "共享黑板（shared_blackboard）已足以回答时无需调用；需要核实具体细节时按需调用。",
        PerceptionReadRequest,
        execute,
    )
