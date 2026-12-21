"""Run each configured account independently and signal only the account with new work."""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterable

from purin.agent.core.balance import BalancePausedError

logger = logging.getLogger(__name__)

_INITIAL_BACKOFF = 5.0


class AccountWorkerLoop:
    def __init__(self, users: Iterable[str], name: str, max_backoff: float) -> None:
        self._wakes = {user: asyncio.Event() for user in users}
        self._name = name
        self._max_backoff = max_backoff
        self._retrying_accounts = 0

    @property
    def retrying(self) -> bool:
        """Whether any account is waiting for its next retry."""
        return self._retrying_accounts > 0

    def wakeup(self, user_id: str | None) -> None:
        if user_id is None:
            for wake in self._wakes.values():
                wake.set()
        elif (target := self._wakes.get(user_id)) is not None:
            target.set()

    async def wait_for_work_or_wakeup[T](
        self, user: str, work: asyncio.Task[T], delay: float,
    ) -> None:
        """Let an active step reconsider its deadline when the account is signalled."""
        wake = self._wakes[user]
        wake.clear()
        signal = asyncio.create_task(wake.wait())
        try:
            await asyncio.wait((work, signal), timeout=delay, return_when=asyncio.FIRST_COMPLETED)
        finally:
            signal.cancel()
            await asyncio.gather(signal, return_exceptions=True)

    async def run(self, step: Callable[[str], Awaitable[float]]) -> None:
        """A step returns seconds to the next check, or zero to continue processing."""
        async with asyncio.TaskGroup() as group:
            for user, wake in self._wakes.items():
                group.create_task(self._run_user(user, wake, step), name=f"{self._name}-{user}")

    async def _run_user(
        self, user: str, wake: asyncio.Event, step: Callable[[str], Awaitable[float]],
    ) -> None:
        backoff = _INITIAL_BACKOFF
        while True:
            wake.clear()
            try:
                delay = await step(user)
                if delay > 0:
                    try:
                        await asyncio.wait_for(wake.wait(), timeout=delay)
                    except TimeoutError:
                        pass
                else:
                    await asyncio.sleep(0)
            except BalancePausedError:
                logger.warning("模型余额不足，后台调用已暂停", extra={"agent": self._name})
                backoff = _INITIAL_BACKOFF
            except (Exception, asyncio.CancelledError) as exc:
                if isinstance(exc, asyncio.CancelledError):
                    task = asyncio.current_task()
                    if task is not None and task.cancelling():
                        raise
                logger.warning(
                    "后台任务稍后重试",
                    extra={"agent": self._name, "user_id": user, "error_type": type(exc).__name__},
                )
                self._retrying_accounts += 1
                try:
                    await asyncio.sleep(backoff)
                finally:
                    self._retrying_accounts -= 1
                backoff = min(self._max_backoff, backoff * 2)
            else:
                backoff = _INITIAL_BACKOFF
