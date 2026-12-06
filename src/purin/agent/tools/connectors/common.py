"""Shared connector tool arguments and JSON results."""

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Annotated

from pydantic import Field

from purin.agent import ToolResult
from purin.events.storage.sqlite import SQLiteStore

type NonEmptyStr = Annotated[str, Field(min_length=1, max_length=256)]


@dataclass(frozen=True, slots=True)
class ConnectorScope:
    user_id: str
    conversation_id: str | None = None

    @classmethod
    def resolve(cls, store: SQLiteStore, target: "str | ConnectorScope") -> "ConnectorScope":
        if isinstance(target, str):
            return cls(store.get_conversation_user(target), target)
        return target


def json_result(data: Mapping[str, object], *, is_error: bool = False) -> ToolResult:
    return ToolResult(json.dumps(data, ensure_ascii=False), is_error=is_error)
