"""合并线的显示时区，以及管理后台回看历史主会话输入时标注的预算。"""

from dataclasses import dataclass
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


@dataclass(frozen=True, slots=True)
class TimelinePolicy:
    delivery_tokens: int = 800
    timezone: str = "Asia/Shanghai"

    def __post_init__(self) -> None:
        if type(self.delivery_tokens) is not int or self.delivery_tokens < 128:
            raise ValueError("delivery_tokens must be an integer >= 128")
        try:
            ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError, TypeError) as exc:
            raise ValueError("timezone must name an available IANA timezone") from exc
