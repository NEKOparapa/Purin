"""会话发言、异步提问与静默结束。"""

import json
from collections.abc import Callable
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from purin.agent import Tool, ToolContext, ToolResult
from purin.agent.tools.devices.parameters import DeviceTitle
from purin.events.storage.repositories import questions
from purin.events.storage.sqlite import SQLiteStore

type Messages = Annotated[
    list[Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]],
    Field(min_length=1, description="reply 的聊天消息，按顺序逐条发送给当前回复目标。"),
]
type QuestionText = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1, max_length=questions.MAX_QUESTION_LEN),
]
type OptionText = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=questions.MAX_OPTION_LEN)
]
type EndTurn = Annotated[
    bool, Field(description="成功后结束本轮，跳过剩余工具调用。默认 false，继续工作。")
]


class _MessageModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ReplyOnlyRequest(_MessageModel):
    action: Literal["reply"]
    messages: Messages
    end_turn: EndTurn = False


class _QuestionOptions(_MessageModel):
    options: list[OptionText] = Field(
        default_factory=list, max_length=questions.MAX_OPTIONS, description="ask 的预设选项。"
    )
    multi_select: bool = Field(default=False, description="ask 是否允许多选。")
    allow_custom: bool = Field(default=True, description="ask 是否允许自定义回答。")

    @model_validator(mode="after")
    def validate_options(self) -> Self:
        if len(set(self.options)) != len(self.options):
            raise ValueError("预设选项不能重复")
        if not self.options and not self.allow_custom:
            raise ValueError("未提供预设选项时必须允许自定义输入")
        return self


class AskOnlyRequest(_QuestionOptions):
    action: Literal["ask"]
    title: DeviceTitle
    question: QuestionText


class UserMessageRequest(_QuestionOptions):
    action: Literal["reply", "ask"]
    messages: Messages | None = None
    title: DeviceTitle | None = Field(default=None, description="ask 的提问标题。")
    question: QuestionText | None = Field(default=None, description="ask 的问题正文。")
    end_turn: EndTurn = False

    @model_validator(mode="after")
    def validate_action(self) -> Self:
        if self.action == "reply":
            if self.messages is None:
                raise ValueError("reply 需要 messages")
            if self.model_fields_set.difference(ReplyOnlyRequest.model_fields):
                raise ValueError("reply 只接受 messages 和 end_turn")
        elif self.title is None or self.question is None or "messages" in self.model_fields_set:
            raise ValueError("ask 需要 title 和 question，不能传 messages")
        return self


class EndSessionRequest(_MessageModel):
    pass


def user_message_tool(
    store: SQLiteStore,
    conversation: str | None,
    reply_device_id: Callable[[], str | None],
    *,
    ask_only: bool = False,
) -> Tool[Any]:
    user = store.get_conversation_user(conversation) if conversation is not None else None
    if ask_only and conversation is None:
        raise ValueError("提问需要绑定会话")

    async def execute(
        args: UserMessageRequest | ReplyOnlyRequest | AskOnlyRequest, context: ToolContext
    ) -> ToolResult:
        if args.action == "reply":
            if ask_only or isinstance(args, AskOnlyRequest) or not args.messages:
                return context.error("当前运行不能发送聊天消息")
            return ToolResult(
                f"已提交 {len(args.messages)} 条发言。",
                replies=tuple(args.messages),
                end_session=args.end_turn,
            )

        if conversation is None or user is None or isinstance(args, ReplyOnlyRequest):
            return context.error("当前运行不能发起提问")
        if not context.run_id:
            return context.error("提问需要已登记的 Agent 运行")
        if store.schedules.support_only(context.run_id):
            return context.error("仅由支援日程唤醒时不能发起异步提问")
        assert args.title is not None and args.question is not None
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
                    "message": "提问已发至本会话各设备，用户的回答将直接作为聊天消息发来。",
                },
                ensure_ascii=False,
            ),
            end_session=not ask_only and isinstance(args, UserMessageRequest) and args.end_turn,
        )

    request: type[UserMessageRequest | ReplyOnlyRequest | AskOnlyRequest]
    reply = "reply 用 messages 立即向当前回复目标逐条发言，后续答复无需重复。"
    ask = (
        "ask 用 title 和 question 向各设备发出临时卡片，可提供选项。不要再把同一问题发到聊天。"
        "立即返回提问 ID，用户的回答将直接作为聊天消息发来。"
    )
    if ask_only:
        request = AskOnlyRequest
        description = ask
    elif conversation is None:
        request = ReplyOnlyRequest
        description = reply
    else:
        request = UserMessageRequest
        description = reply + ask + "需要等待回答时设 end_turn=true。"
    if not ask_only:
        description += "默认继续工作。设 end_turn=true 时，成功后跳过剩余工具并结束本轮。"
    return Tool("user_message", description, request, execute)


async def _end_session(request: EndSessionRequest, context: ToolContext) -> ToolResult:
    return ToolResult("终止成功", end_session=True)


def conversation_reply_tools(
    store: SQLiteStore, conversation: str | None, reply_device_id: Callable[[], str | None]
) -> tuple[Tool[Any], ...]:
    return (
        user_message_tool(store, conversation, reply_device_id),
        Tool(
            "end_session",
            "静默结束当前这轮运行。收到后台通知后，可直接结束，也可先调查再决定。"
            "有待答的用户问题时先答复。成功后跳过剩余工具，停止请求模型，保留会话历史。",
            EndSessionRequest,
            _end_session,
        ),
    )
