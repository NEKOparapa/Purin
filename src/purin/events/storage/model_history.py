"""将完整运行记录投影为主模型的可见消息，保留原始审计位置与摘要校验边界。"""

import sqlite3
from bisect import bisect_left
from dataclasses import dataclass, replace

from purin.agent.context.types import ContextCheckpoint, HistoryPrefix
from purin.agent.core.types import AssistantMessage, Message, ToolResultMessage, UserMessage
from purin.events.storage.codec import decode_messages


@dataclass(frozen=True, slots=True)
class HistoryCursor:
    seq: int
    audit_offset: int
    prefix: HistoryPrefix
    data_version: int


@dataclass(frozen=True, slots=True)
class HistoryWindow:
    """Runner 工作窗口。omitted 相对窗口计数，audit_offset 包含之前被过滤的消息。"""

    messages: tuple[Message, ...]
    omitted: tuple[int, ...]
    cursor: HistoryCursor | None = None
    checkpoint: ContextCheckpoint | None = None

    @property
    def prefix(self) -> HistoryPrefix | None:
        return self.cursor.prefix if self.cursor else None

    @property
    def audit_offset(self) -> int:
        return self.cursor.audit_offset if self.cursor else 0

    @property
    def audit_length(self) -> int:
        return self.audit_offset + len(self.messages) + len(self.omitted)

    def valid_for_read(self, read_count: int) -> bool:
        """摘要不能切开工具批次，也不能越过已确认的模型读取位置。"""
        if not self.checkpoint or not self.cursor:
            return False
        prefix = self.cursor.prefix
        cut = self.checkpoint.summarized_messages - prefix.count
        read = read_count - self.audit_offset
        return (
            0 < cut < len(self.messages)
            and not isinstance(self.messages[cut], ToolResultMessage)
            and cut <= read - bisect_left(self.omitted, read)
            and prefix.digest(self.messages[:cut]) == self.checkpoint.prefix_digest
        )


def model_history_end(messages: tuple[Message, ...], read_prefix: int | None) -> int:
    """A budget failure preserves confirmed reads and their settled tool exchanges."""
    if read_prefix is None:
        return len(messages)
    for index in range(len(messages) - 1, read_prefix - 1, -1):
        if isinstance(messages[index], ToolResultMessage):
            return index + 1
    return read_prefix


# Old transcripts also contain the retired reader. Leave raw query results in the
# audit log only, including when resuming a conversation created before event_query.
_HISTORY_QUERIES = {"perception_read", "event_query"}


def _project_history(
    messages: tuple[Message, ...], visible: list[Message], omitted: list[int],
) -> None:
    for index, message in enumerate(messages, start=len(visible) + len(omitted)):
        if (
            isinstance(message, UserMessage) and message.source == "timeline"
            or (isinstance(message, ToolResultMessage)
                and message.name in _HISTORY_QUERIES)
        ):
            omitted.append(index)
            continue
        if isinstance(message, AssistantMessage):
            calls = tuple(
                call for call in message.tool_calls
                if call.name not in _HISTORY_QUERIES
            )
            if len(calls) != len(message.tool_calls):
                if not calls and not message.text:
                    omitted.append(index)
                    continue
                # Provider replay data also carries the original calls and arguments.
                message = replace(
                    message, tool_calls=calls, provider_data={},
                    finish_reason="tool_calls" if calls else "stop",
                )
        visible.append(message)


def project_rows(
    rows: sqlite3.Cursor, *, cursor: HistoryCursor | None = None,
    checkpoint: ContextCheckpoint | None = None,
) -> HistoryWindow:
    visible: list[Message] = []
    omitted: list[int] = []
    # 只跳过完整运行，保留摘要末条消息所在的运行来验证局部切点和工具边界。
    cut = checkpoint.summarized_messages - cursor.prefix.count if checkpoint and cursor else 0
    seq = covered = skipped = 0
    for row in rows:
        messages = decode_messages(row["messages"])
        end = model_history_end(messages, row["read_prefix"])
        start = len(visible) + len(omitted)
        _project_history(messages[:end], visible, omitted)
        omitted.extend(range(start + end, start + len(messages)))
        if len(visible) < cut:
            seq, covered, skipped = row["seq"], len(visible), len(omitted)

    if not checkpoint or not cursor:
        return HistoryWindow(tuple(visible), tuple(omitted))
    prefix = cursor.prefix.extend(tuple(visible[:covered]))
    offset = cursor.audit_offset + covered + skipped
    next_cursor = HistoryCursor(seq or cursor.seq, offset, prefix, cursor.data_version)
    return HistoryWindow(
        tuple(visible[covered:]),
        tuple(index - covered - skipped for index in omitted[skipped:]),
        next_cursor, checkpoint,
    )
