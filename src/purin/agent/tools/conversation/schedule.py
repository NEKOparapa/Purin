"""查询、新建和编辑指定会话的日程。"""

import json
from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING, Annotated, Any, Literal, Self, cast
from uuid import uuid4
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, BaseModel, BeforeValidator, ConfigDict, Field, model_validator

from purin.agent import Tool, ToolContext, ToolResult
from purin.agent.tools.devices.messaging import DeviceNotifier
from purin.agent.tools.devices.parameters import (
    DeviceNotifyRequest,
    DeviceTargets,
    DeviceTitle,
    NotificationFields,
)
from purin.events.core.schedule import AgentRole, ScheduleAction, ScheduleEntry, ScheduleStatus
from purin.events.core.support import LocalTime
from purin.events.storage.sqlite import SQLiteStore
from purin.memory.security import validate_content

if TYPE_CHECKING:
    from purin.agent.tools.support import SupportSession


type Weekdays = Annotated[
    list[Annotated[int, Field(ge=1, le=7)]], Field(min_length=1, max_length=7)
]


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
        default=None, description="按 scheduled、paused 或 triggered 筛选。"
    )
    action: ScheduleAction | None = Field(
        default=None, description="按 notify_agent（执行任务）或 notify_device（设备提醒）筛选。"
    )
    recipient: AgentRole | None = Field(None, description="按执行工作的一方 main 或 support 筛选。")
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
            v is not None
            for v in (self.start, self.end, self.status, self.action, self.recipient, self.cursor)
        ):
            raise ValueError("按 id 读取单条日程时不要同时传入列表筛选参数")
        if self.start is not None and self.end is not None and self.end <= self.start:
            raise ValueError("end 必须晚于 start")
        return self


class _AgentTiming(_ScheduleModel):
    recipient: AgentRole | None = Field(
        None, description="工作接收方 main（主 Agent）或 support（支援 Agent）。新建时默认自己。"
    )
    daily_time: LocalTime | None = Field(
        None, description="周期执行的本地时间 HH:MM，与 trigger_at 二选一。"
    )
    weekdays: Weekdays | None = Field(
        None, description="搭配 daily_time，周一至周日为 1 至 7。省略则每天。"
    )
    until_at: ScheduleTime | None = Field(
        None, description="可选的日程截止时间，须含时区。截止时刻不再执行。"
    )

    @model_validator(mode="after")
    def validate_days(self) -> Self:
        if self.weekdays and len(set(self.weekdays)) != len(self.weekdays):
            raise ValueError("weekdays 不能重复")
        return self


class _ScheduleFields(_AgentTiming):
    title: str = Field(min_length=1, max_length=256, description="日程或提醒标题。")
    trigger_at: ScheduleTime | None = Field(
        default=None,
        description="单次执行，带时区的 ISO 8601 触发时间（如 2026-12-11T09:00:00+08:00）。",
    )
    content: str = Field(
        default="",
        max_length=16000,
        description="交给接收方的工作说明，或直接展示给用户的提醒正文。",
    )

    @model_validator(mode="after")
    def validate_time(self) -> Self:
        if (self.trigger_at is None) == (self.daily_time is None) or (
            self.weekdays and not self.daily_time
        ):
            raise ValueError("单次填 trigger_at，周期填 daily_time，可加 weekdays")
        return self


class AgentScheduleWriteRequest(_ScheduleFields):
    action: Literal["notify_agent"] = "notify_agent"


class ScheduleWriteRequest(_ScheduleFields, NotificationFields):
    action: ScheduleAction = Field(
        default="notify_agent",
        description="notify_agent 到点执行工作。notify_device 到点直接通知 targets 中的设备。",
    )

    def notification(self) -> DeviceNotifyRequest:
        return DeviceNotifyRequest(
            title=self.title,
            body=self.content,
            targets=self.targets,
            attachments=self.attachments,
            expires_at=self.expires_at,
        )

    @model_validator(mode="after")
    def validate_action(self) -> Self:
        if self.action == "notify_agent":
            if self.model_fields_set.intersection(NotificationFields.model_fields):
                raise ValueError("targets、attachments 和 expires_at 仅适用于 notify_device")
        else:
            if self.recipient is not None:
                raise ValueError("设备提醒不能指定 Agent，请用 targets 选择设备")
            self.notification()
            if self.trigger_at and self.expires_at and self.expires_at <= self.trigger_at:
                raise ValueError("expires_at 必须晚于 trigger_at")
        return self


class DeviceScheduleWriteRequest(ScheduleWriteRequest):
    action: Literal["notify_device"] = "notify_device"
    title: DeviceTitle
    targets: DeviceTargets
    content: str = Field(default="", max_length=4000, description="直接展示给用户的提醒正文。")


class ScheduleEditRequest(_AgentTiming):
    pause: bool | None = Field(None, description="设为 true 暂停日程，false 恢复。")
    expected_version: int | None = Field(
        None, ge=1, description="可传查询结果中的 revision 防止覆盖新修改。"
    )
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
        changed = any(
            v is not None
            for v in (
                self.title,
                self.content,
                self.trigger_at,
                self.recipient,
                self.daily_time,
                self.weekdays,
                self.until_at,
                self.pause,
            )
        )
        if self.delete and changed:
            raise ValueError("delete=true 时不要同时传入修改字段")
        if not self.delete and not changed:
            raise ValueError("请至少提供一个要修改的字段，或设 delete=true")
        return self


def create_schedule_tools(
    store: SQLiteStore,
    conversation_id: str,
    timezone: str,
    *,
    notifier: DeviceNotifier | None = None,
    device_only: bool = False,
    support: "SupportSession | None" = None,
) -> tuple[
    Tool[ScheduleReadRequest],
    Tool[AgentScheduleWriteRequest | ScheduleWriteRequest],
    Tool[ScheduleEditRequest],
]:
    user = store.get_conversation_user(conversation_id)
    zone = ZoneInfo(timezone)
    actor: AgentRole = "support" if support is not None else "main"
    if support and (
        support.u != user
        or support.room != conversation_id
        or support.r.store is not store
        or notifier
    ):
        raise ValueError("支援日程作用域不匹配")

    def perform[T](fn: Callable[[], T], *, write: bool = False) -> T:
        return cast(T, support.view(fn, write)) if support else fn()

    if device_only and notifier is None:
        raise ValueError("设备提醒需要设备绑定")
    if notifier is not None and (
        notifier.store is not store
        or notifier.user != user
        or notifier.conversation != conversation_id
    ):
        raise ValueError("通知工具与日程会话不一致")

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

    def query(args: ScheduleReadRequest) -> ToolResult:
        try:
            if args.id is not None:
                item = store.schedules.get_schedule(
                    user_id=user, conversation_id=conversation_id, id=args.id
                )
                if support and item.action != "notify_agent":
                    raise LookupError
                detail = entry_data(item)
                if item.action == "notify_device":
                    detail.update(
                        store.schedules.notification_details(user, conversation_id, item.id)
                    )
                return result("get", item=detail)
            if support and args.action == "notify_device":
                raise ValueError("支援 Agent 只能查询工作安排")
            items, cursor = store.schedules.list_schedules(
                user_id=user,
                conversation_id=conversation_id,
                start=args.start,
                end=args.end,
                status=args.status,
                action="notify_agent" if support else args.action,
                recipient=args.recipient,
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

    async def read(args: ScheduleReadRequest, _: ToolContext) -> ToolResult:
        try:
            return perform(lambda: query(args))
        except (LookupError, ValueError) as exc:
            return ToolResult(str(exc), is_error=True)

    async def write(
        args: AgentScheduleWriteRequest | ScheduleWriteRequest, context: ToolContext
    ) -> ToolResult:
        try:
            if args.action == "notify_device":
                if notifier is None or not isinstance(args, ScheduleWriteRequest):
                    raise ValueError("本次运行无法安排设备通知")
                receipt = await notifier.send(
                    args.notification(),
                    context,
                    trigger_at=args.trigger_at,
                    daily_time=args.daily_time,
                    weekdays=args.weekdays,
                    until_at=args.until_at,
                )
                # Keep the schedule id distinct from the notification id, including on retries.
                sid = receipt["schedule_id"]
                fields = {
                    "schedule_id": sid,
                    "notification_id": receipt["id"],
                    "delivery_status": receipt["status"],
                    "targets": receipt["targets"],
                    "attachment_count": receipt["attachment_count"],
                }
                if sid is None:
                    return result("create", **fields)
                item = store.schedules.get_schedule(
                    user_id=user, conversation_id=conversation_id, id=sid
                )
                return result("create", item=entry_data(item), **fields)
            if device_only:
                raise ValueError("当前运行只能安排设备通知")
            if support:
                validate_content(args.model_dump_json())
            sid = "sch_" + uuid4().hex
            item = perform(
                lambda: store.schedules.create_schedule(
                    user_id=user,
                    conversation_id=conversation_id,
                    title=args.title,
                    content=args.content,
                    trigger_at=args.trigger_at,
                    recipient=args.recipient or actor,
                    created_by=actor,
                    daily_time=args.daily_time,
                    weekdays=args.weekdays,
                    until_at=args.until_at,
                    run_id=None if support else context.run_id,
                    call_id=context.call_id,
                    schedule_id=sid,
                ),
                write=True,
            )
            return result(
                "create", item=entry_data(item), schedule_id=item.id, staged=bool(support)
            )
        except (LookupError, ValueError, OverflowError) as exc:
            return ToolResult(str(exc), is_error=True)

    async def edit(args: ScheduleEditRequest, _: ToolContext) -> ToolResult:
        try:
            revision = args.expected_version
            if support:
                validate_content(args.model_dump_json())
                if revision is None:
                    revision = perform(
                        lambda: store.schedules.get_schedule(
                            user_id=user, conversation_id=conversation_id, id=args.id
                        )
                    ).revision

            def apply() -> ScheduleEntry:
                if args.delete:
                    return store.schedules.delete_schedule(
                        user_id=user,
                        conversation_id=conversation_id,
                        id=args.id,
                        actor=actor,
                        expected_version=revision,
                    )
                return store.schedules.update_schedule(
                    user_id=user,
                    conversation_id=conversation_id,
                    id=args.id,
                    actor=actor,
                    expected_version=revision,
                    title=args.title,
                    content=args.content,
                    trigger_at=args.trigger_at,
                    recipient=args.recipient,
                    daily_time=args.daily_time,
                    weekdays=args.weekdays,
                    until_at=args.until_at,
                    pause=args.pause,
                )

            item = perform(apply, write=True)
            return result(
                "delete" if args.delete else "update", item=entry_data(item), staged=bool(support)
            )
        except LookupError:
            return ToolResult("本会话中找不到这项安排。", is_error=True)
        except (ValueError, OverflowError) as exc:
            return ToolResult(str(exc), is_error=True)

    write_type: type[AgentScheduleWriteRequest | ScheduleWriteRequest]
    work_desc = (
        "安排本会话的工作，recipient 选 main 或 support，默认自己。"
        "单次填 trigger_at，周期填 daily_time，可加 weekdays。"
    )
    if device_only:
        write_type = DeviceScheduleWriteRequest
        description = "仅创建设备提醒，action 使用 notify_device，不能唤醒主 Agent。"
    elif notifier is None:
        write_type = AgentScheduleWriteRequest
        description = work_desc + ("整轮成功后生效，不能直接通知用户。" if support else "")
    else:
        write_type = ScheduleWriteRequest
        description = (
            "安排本会话的工作用 notify_agent（默认），recipient 选 main 或 support，默认自己。"
            "单次和重复提醒都用 notify_device 直接投递，无需唤醒 Agent 转发。"
        )
    if notifier is not None:
        description += (
            "单次用带时区的 trigger_at，周期用 daily_time，可加 weekdays 和 until_at。"
            "targets 从 device_statuses 选择。"
            "content 和 attachments 至少填一项。"
        )
        if not device_only:
            description += "改期或取消时将返回的 schedule_id 作为 schedule_edit 的 id。"

    return (
        Tool(
            "schedule_read",
            f"查询本会话的日程安排（默认时区 {timezone}）。省略 id 分页列出安排，"
            + (
                "仅工作安排。传入 id 读取正文。"
                if support
                else "可按 action 筛选任务或设备提醒。传入 id 读取正文和提醒详情。"
            ),
            ScheduleReadRequest,
            read,
        ),
        Tool(
            "schedule_write",
            description,
            write_type,
            write,
        ),
        Tool(
            "schedule_edit",
            "按 id 修改待触发日程（改标题、时间或正文），或设 delete=true 删除/取消安排"
            + (
                "。支援 Agent 只可改动自己创建的日程。"
                if support
                else "（含定时设备通知）。可先用 schedule_read 查询安排的 id。"
            ),
            ScheduleEditRequest,
            edit,
        ),
    )
