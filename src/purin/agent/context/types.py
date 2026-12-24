"""上下文预算、状态与可替换管理策略的公共协议。"""

import hashlib
import json
import re
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from functools import lru_cache
from typing import Literal, Protocol

from purin.agent.core.errors import AgentError
from purin.agent.core.types import AgentContext, ImageMessage, Message, UserMessage
from purin.token_counting import count_tokens


class ContextLimitError(AgentError):
    """必要上下文或摘要请求无法在所配置的预算内表示。"""


class SummaryError(AgentError):
    """摘要模型没有返回可用、完整且符合输出预算的摘要。"""


@dataclass(frozen=True, slots=True)
class ContextBudget:
    """模型窗口与输出预留；最近原文和摘要预算均以计数器的单位计算。"""

    context_window: int
    reserve_tokens: int = 4096
    keep_recent_tokens: int = 8192
    max_summary_tokens: int = 2048

    def __post_init__(self) -> None:
        for name, value, minimum in (
            ("context_window", self.context_window, 1),
            ("reserve_tokens", self.reserve_tokens, 0),
            ("keep_recent_tokens", self.keep_recent_tokens, 0),
            ("max_summary_tokens", self.max_summary_tokens, 1),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
                raise ValueError(f"{name} must be an integer >= {minimum}")
        if self.reserve_tokens >= self.context_window:
            raise ValueError("reserve_tokens must be smaller than context_window")
        if self.keep_recent_tokens + self.max_summary_tokens >= self.input_limit:
            raise ValueError("Recent context and summary budgets must leave room for fixed context")

    @property
    def input_limit(self) -> int:
        return self.context_window - self.reserve_tokens


@dataclass(frozen=True, slots=True)
class ContextState:
    """最近一次成功准备后的摘要及压缩统计，不包含完整历史副本。"""

    summary: str = ""
    summarized_messages: int = 0
    compactions: int = 0
    last_input_tokens: int | None = None


@dataclass(frozen=True, slots=True)
class ContextCheckpoint:
    """可重放的摘要。summarized_messages 是完整历史中第一条保留原文的索引。"""

    summary: str
    summarized_messages: int
    prefix_digest: str
    compactions: int

    def __post_init__(self) -> None:
        if not isinstance(self.summary, str) or not self.summary.strip():
            raise ValueError("Checkpoint summary must contain text")
        for value in (self.summarized_messages, self.compactions):
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(
                    "Checkpoint message and compaction counts must be positive integers"
                )
        if not isinstance(self.prefix_digest, str) or not re.fullmatch(
            r"[0-9a-f]{64}", self.prefix_digest
        ):
            raise ValueError("Checkpoint requires a SHA-256 prefix digest")


class HistoryPrefix:
    """已校验历史的可续算指纹。只在进程内保留 SHA 状态，不缓存原文。"""

    def __init__(self) -> None:
        self._hash = hashlib.sha256(b"[")
        self._count = 0

    @property
    def count(self) -> int:
        return self._count

    def extend(self, messages: tuple[Message, ...]) -> "HistoryPrefix":
        if not messages:
            return self
        # 与原来一次性编码整个 JSON 数组的格式一致，暂不写入最后的 ]。
        result = HistoryPrefix()
        result._hash = self._hash.copy()
        if self._count:
            result._hash.update(b",")
        data = json.dumps(
            [asdict(message) for message in messages],
            ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
        )
        result._hash.update(data[1:-1].encode("utf-8"))
        result._count = self._count + len(messages)
        return result

    def digest(self, messages: tuple[Message, ...]) -> str:
        complete = self.extend(messages)._hash.copy()
        complete.update(b"]")
        return complete.hexdigest()


def history_digest(messages: tuple[Message, ...]) -> str:
    """对持久化消息的角色、正文、来源和完整工具协议取规范化指纹。"""
    return HistoryPrefix().digest(messages)


@dataclass(frozen=True, slots=True)
class ManagedContext:
    """经过预算校验、可以发给模型的上下文投影。"""

    context: AgentContext
    estimated_tokens: int
    input_limit: int
    compacted: bool = False
    summarized_messages: int = 0


@dataclass(slots=True)
class SummaryTrace:
    """One compression attempt, separate from the model transcript and durable checkpoint."""

    added: int
    covered: int
    limit: int
    unit: str
    status: Literal["running", "completed", "failed", "cancelled"] = "running"
    text: str = ""
    used: int | None = None
    retries: list[int] = field(default_factory=list)
    error: str | None = None


@dataclass(frozen=True, slots=True)
class SummaryRequest:
    """增量摘要请求；messages 仅包含上次摘要之后新移出的历史。"""

    messages: tuple[Message, ...]
    previous_summary: str
    max_tokens: int
    role: Literal["main", "subagent"]
    trace: SummaryTrace | None = field(default=None, compare=False, repr=False)


class TokenCounter(Protocol):
    """为上下文和摘要正文计数；实现应使用相同的非负整数单位。"""

    def count(self, context: AgentContext) -> int: ...

    def count_text(self, text: str) -> int: ...


class EstimatedTokenCounter:
    """用内置 DeepSeek V4 分词器估算，另计消息协议和图片开销。"""

    def __init__(self) -> None:
        # Admission, compaction and tool receipts repeatedly count unchanged messages.
        # Keep the bounded cache local to this runner, never across accounts.
        self._part = lru_cache(maxsize=128)(count_tokens)

    def count_text(self, text: str) -> int:
        return count_tokens(text)

    def _serialized(self, value: object) -> int:
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        return sum(self._part(text[i : i + 8192]) for i in range(0, len(text), 8192))

    def count(self, context: AgentContext) -> int:
        context = context.for_model()
        total = 16 + self._serialized(context.system_prompt)
        total += sum(4 + self._serialized(asdict(tool)) for tool in context.tools)
        for message in context.messages:
            if isinstance(message, ImageMessage):
                total += 1024 * len(message.images)
            payload = (
                {"text": message.text, "role": "user"}
                if isinstance(message, UserMessage)
                else asdict(message)
            )
            total += 4 + self._serialized(payload)
        return total


class Summarizer(Protocol):
    """将旧摘要和新增历史合并为一个完整摘要，失败或取消时抛出异常。"""

    async def summarize(self, request: SummaryRequest) -> str: ...


class ContextManager(Protocol):
    """每个会话持有独立实例；管理器可以替换压缩方式及上下文选择策略。

    返回时应保留 reference_messages 和 reply_task，预算按 context.for_model()
    计数。历史摘要仅使用 context.messages。
    """

    @property
    def state(self) -> ContextState: ...

    async def prepare(self, context: AgentContext) -> ManagedContext: ...

    def reset(self) -> None: ...


type ContextManagerFactory = Callable[[], ContextManager]
