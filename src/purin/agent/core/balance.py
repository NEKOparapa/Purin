"""Pause model requests sharing a depleted credential until the operator resumes it."""

from collections.abc import AsyncIterator, Callable
from typing import TYPE_CHECKING

from purin.agent.core.types import AgentContext, Model, ModelEvent

if TYPE_CHECKING:
    from purin.config.api_keys import APIKeyRegistry


class BalancePausedError(RuntimeError):
    def __init__(self) -> None:
        super().__init__(
            "模型余额不足，调用已暂停。充值后请在后台「模型密钥」恢复调用，或更换密钥。"
        )


def _insufficient_balance(exc: Exception) -> bool:
    if getattr(exc, "status_code", None) == 402:
        return True
    code = getattr(exc, "code", None)
    return isinstance(code, str) and code.lower() in {
        "insufficient_balance",
        "balance_insufficient",
    }


class BalanceAwareModel:
    """Pin each request to its actual key, even if the operator changes it mid-stream."""

    def __init__(
        self, factory: Callable[[str], Model], keys: "APIKeyRegistry | None" = None, slot: str = ""
    ):
        self._factory = factory
        self._keys = keys
        self._slot = slot
        self._paused = False

    @classmethod
    def wrap(cls, model: Model) -> "BalanceAwareModel":
        if isinstance(model, cls):
            return model
        return cls(lambda _: model)

    @property
    def paused(self) -> bool:
        if self._keys is None:
            return self._paused
        return self._keys.balance_paused(self._slot)

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        keys = self._keys
        key = keys.provider(self._slot)() if keys is not None else ""
        if self._paused or (keys is not None and keys.balance_paused(self._slot, key)):
            raise BalancePausedError()
        try:
            stream = self._factory(key).stream(context)
            try:
                async for event in stream:
                    yield event
            finally:
                close = getattr(stream, "aclose", None)
                if close is not None:
                    await close()
        except Exception as exc:
            if not _insufficient_balance(exc):
                raise
            if keys is None:
                self._paused = True
            else:
                keys.pause_balance(self._slot, key)
            raise BalancePausedError() from exc
