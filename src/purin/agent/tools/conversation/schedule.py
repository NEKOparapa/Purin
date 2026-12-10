"""查询、新建和编辑指定会话的日程。"""

import json
from datetime import datetime
from typing import Annotated, Any, Self
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, BaseModel, BeforeValidator, ConfigDict, Field, model_validator

from purin.agent import Tool, ToolContext, ToolResult
from purin.events.core.schedule import ScheduleEntry, ScheduleStatus
from purin.events.storage.sqlite import SQLiteStore


def _parse_time(value: object) -> object:
    # Tool arguments arrive as JSON strings; Runner validates Python inputs in strict mode.
    return datetime.fromisoformat(value) if isinstance(value, str) else value


type ScheduleTime = Annotated[AwareDatetime, BeforeValidator(_parse_time)]


class _ScheduleModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ScheduleReadRequest(_ScheduleModel):
    id: str | None = Field(
        default=None,
        min_length=1,
        max_length=256,
        description="传入日程 ID 时读取该条安排的完整正文；省略时分页列出安排。",
    )
    start: ScheduleTime | None = Field(
        default=None, description="列表筛选触发时间的起点（含），须含时区。"
    )
    end: ScheduleTime | None = Field(
        default=None, description="列表筛选触发时间的终点（不含），须含时区。"
    )
    status: ScheduleStatus | None = Field(
        default=None, description="按 scheduled（待触发）或 triggered（已触发）筛选。"
    )
    limit: int = Field(default=12, ge=1, le=100, description="列表每页数量，默认 12。")
    cursor: str | None = Field(
        default=None,
        min_length=1,
        max_length=1024,
        description="继续翻页时沿用筛选条件，传上一页返回的 next_cursor。",
    )

    @model_validator(mode="after")
    def validate_query(self) -> Self:
        if self.id is not None and any(
            v is not None for v in (self.start, self.end, self.status, self.cursor)
        ):
            raise ValueError("按 id 读取单条日程时不要同时传入列表筛选参数")
        if self.start is not None and self.end is not None and self.end <= self.start:
            raise ValueError("end 必须晚于 start")
        return self


class ScheduleWriteRequest(_ScheduleModel):
    title: str = Field(min_length=1, max_length=256, description="日程或提醒标题。")
    trigger_at: ScheduleTime = Field(
        description="带时区的 ISO 8601 触发时间（如 2026-12-11T09:00:00+08:00）。"
    )
    content: str = Field(
        default="",
        max_length=16000,
        description="可选，到点唤醒主 Agent 时附带的正文或背景说明。",
    )


class ScheduleEditRequest(_ScheduleModel):
    id: str = Field(
        min_length=1,
        max_length=256,
        description="目标日程 ID（可先通过 schedule_read 查询）。",
    )
    title: str | None = Field(
        default=None, min_length=1, max_length=256, description="新标题；不改则省略。"
    )
    trigger_at: ScheduleTime | None = Field(
        default=None, description="新的带时区 ISO 8601 触发时间；不改则省略。"
    )
    content: str | None = Field(
        default=None,
        max_length=16000,
        description="新的正文（传空字符串可清空）；不改则省略。",
    )
    delete: bool = Field(
        default=False,
        description="设为 true 时取消并删除该日程（不要与修改字段同时传入）。",
    )

    @model_validator(mode="after")
    def validate_edit(self) -> Self:
        changed = any(v is not None for v in (self.title, self.content, self.trigger_at))
        if self.delete and changed:
            raise ValueError("delete=true 时不要同时传入修改字段")
        if not self.delete and not changed:
            raise ValueError(
                "请至少提供一个要修改的字段（title / trigger_at / content），或设 delete=true"
            )
        return self


def create_schedule_tools(
    store: SQLiteStore, conversation_id: str, timezone: str
) -> tuple[Tool[ScheduleReadRequest], Tool[ScheduleWriteRequest], Tool[ScheduleEditRequest]]:
    user = store.get_conversation_user(conversation_id)
    zone = ZoneInfo(timezone)

    def entry_data(entry: ScheduleEntry, *, brief: bool = False) -> dict[str, Any]:
        data = entry.model_dump(mode="json", exclude={"content"} if brief else set())
        data["trigger_at"] = entry.trigger_at.astimezone(zone).isoformat()
        if entry.triggered_at is not None:
            data["triggered_at"] = entry.triggered_at.astimezone(zone).isoformat()
        return data

    def result(operation: str, **fields: Any) -> ToolResult:
        data = {
            "operation": operation,
            "timezone": timezone,
            "now": store.now_utc().astimezone(zone).isoformat(),
            **fields,
        }
        return ToolResult(json.dumps(data, ensure_ascii=False, separators=(",", ":")))

    async def read(args: ScheduleReadRequest, _: ToolContext) -> ToolResult:
        try:
            if args.id is not None:
                item = store.schedules.get_schedule(
                    user_id=user, conversation_id=conversation_id, id=args.id
                )
                return result("get", item=entry_data(item))
            items, cursor = store.schedules.list_schedules(
                user_id=user,
                conversation_id=conversation_id,
                start=args.start,
                end=args.end,
                status=args.status,
                limit=args.limit,
                cursor=args.cursor,
            )
            return result(
                "list", items=[entry_data(item, brief=True) for item in items], next_cursor=cursor
            )
        except LookupError:
            return ToolResult("本会话中找不到这项安排。", is_error=True)
        except ValueError as exc:
            return ToolResult(str(exc), is_error=True)

    async def write(args: ScheduleWriteRequest, context: ToolContext) -> ToolResult:
        try:
            item = store.schedules.create_schedule(
                user_id=user,
                conversation_id=conversation_id,
                title=args.title,
                content=args.content,
                trigger_at=args.trigger_at,
                action="notify_agent",
                run_id=context.run_id,
                call_id=context.call_id,
            )
            return result("create", item=entry_data(item))
        except ValueError as exc:
            return ToolResult(str(exc), is_error=True)

    async def edit(args: ScheduleEditRequest, _: ToolContext) -> ToolResult:
        try:
            if args.delete:
                item = store.schedules.delete_schedule(
                    user_id=user, conversation_id=conversation_id, id=args.id
                )
                return result("delete", item=entry_data(item))
            item = store.schedules.update_schedule(
                user_id=user,
                conversation_id=conversation_id,
                id=args.id,
                title=args.title,
                content=args.content,
                trigger_at=args.trigger_at,
            )
            return result("update", item=entry_data(item))
        except LookupError:
            return ToolResult("本会话中找不到这项安排。", is_error=True)
        except ValueError as exc:
            return ToolResult(str(exc), is_error=True)

    return (
        Tool(
            "schedule_read",
            f"查询本会话的日程安排（默认时区 {timezone}）。省略 id 分页列出安排，"
            "传入 id 读取完整正文。查当前时间用 time_query，推算工作日/节假日用 calendar_query。",
            ScheduleReadRequest,
            read,
        ),
        Tool(
            "schedule_write",
            "在本会话新建单次日程安排（到点后唤醒本会话主 Agent 并传入标题与正文）。"
            "工作日提醒先用 calendar_query 推算 trigger_at；定时设备通知用 device_messaging。",
            ScheduleWriteRequest,
            write,
        ),
        Tool(
            "schedule_edit",
            "按 id 修改待触发日程（改标题、时间或正文），或设 delete=true 删除/取消安排"
            "（含定时设备通知）。可先用 schedule_read 查询安排的 id。",
            ScheduleEditRequest,
            edit,
        ),
    )
