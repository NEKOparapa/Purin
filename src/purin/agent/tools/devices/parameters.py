"""Model-facing arguments for direct messages and timed device reminders."""

from datetime import datetime
from typing import Annotated, Self

from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)

from purin.events.storage import notifications
from purin.events.storage.repositories import questions


def _time(value: object) -> object:
    return datetime.fromisoformat(value) if isinstance(value, str) else value


class HistoryReference(BaseModel):
    model_config = ConfigDict(extra="forbid")
    history_file_id: Annotated[str, Field(min_length=1, max_length=256)]


class SupportAttachment(BaseModel):
    model_config = ConfigDict(extra="forbid")
    support_id: Annotated[str, Field(min_length=1, max_length=128)]
    artifact_id: Annotated[str, Field(min_length=1, max_length=128)]


type RelativePath = Annotated[str, Field(min_length=1, max_length=1024)]
type OptionText = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=questions.MAX_OPTION_LEN)
]
type DeviceTitle = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=questions.MAX_TITLE_LEN)
]
type DeviceTargets = Annotated[
    list[Annotated[str, Field(min_length=1, max_length=256)]],
    Field(
        min_length=1,
        max_length=128,
        description="从 device_statuses 选择 can_notify 为 true 的设备 ID。",
    ),
]


class NotificationFields(BaseModel):
    model_config = ConfigDict(extra="forbid")
    targets: DeviceTargets = Field(default_factory=list)
    attachments: list[RelativePath | HistoryReference | SupportAttachment] = Field(
        default_factory=list,
        max_length=notifications.MAX_FILES,
        description=(
            "工作目录相对路径、history_file_id 或已接纳的 support_id + artifact_id。"
            "最多 4 个，单个 8 MiB，合计 16 MiB。"
        ),
    )
    expires_at: Annotated[AwareDatetime, BeforeValidator(_time)] | None = Field(
        default=None, description="可选的通知过期时间，使用带时区的 ISO 8601。"
    )


class DeviceNotifyRequest(NotificationFields):
    title: DeviceTitle
    targets: DeviceTargets
    body: Annotated[str, StringConstraints(strip_whitespace=True, max_length=4000)] = Field(
        default="", description="直接面向用户的通知正文。正文和附件至少提供一项。"
    )

    @model_validator(mode="after")
    def validate_notification(self) -> Self:
        if not self.body and not self.attachments:
            raise ValueError("通知需要正文或附件")
        if len(set(self.targets)) != len(self.targets):
            raise ValueError("同一接收设备只能选择一次")
        return self


class UserAskRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: DeviceTitle
    question: Annotated[
        str,
        StringConstraints(
            strip_whitespace=True, min_length=1, max_length=questions.MAX_QUESTION_LEN
        ),
    ] = Field(description="向本会话用户提出的问题。")
    options: list[OptionText] = Field(
        default_factory=list,
        max_length=questions.MAX_OPTIONS,
        description="预设选项。留空时由用户输入回答。",
    )
    multi_select: bool = Field(default=False, description="是否允许多选。")
    allow_custom: bool = Field(default=True, description="是否允许自定义回答。")

    @model_validator(mode="after")
    def validate_question(self) -> Self:
        if len(set(self.options)) != len(self.options):
            raise ValueError("预设选项不能重复")
        if not self.options and not self.allow_custom:
            raise ValueError("未提供预设选项时必须允许自定义输入")
        return self
