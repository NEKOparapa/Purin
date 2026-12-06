"""Prepare a background run's tools and record its model inputs, responses and receipts."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from purin.agent import AgentEvent, AgentRunner, Message, Tool

if TYPE_CHECKING:
    from purin.agent.tools.registry import BackgroundToolFactory
    from purin.events.storage.repositories.agent_runs import AgentRun


def prepare_background_tools(
    run: "AgentRun", user: str, room: str | None, factory: "BackgroundToolFactory | None",
) -> tuple[tuple[Tool[Any], ...], tuple[str, ...]]:
    room, receipts = run.pending_tool_receipts(room)
    return (factory(user, room) if factory else ()), receipts


@contextmanager
def record_agent_messages(
    runner: AgentRunner, append: Callable[[Message], None] | None
) -> Iterator[None]:
    if append is None:
        yield
        return

    recorded = len(runner.state.messages)
    retry_recording = False

    def observe(event: AgentEvent) -> None:
        nonlocal recorded, retry_recording
        if event.type != "message_end" or event.message is None or retry_recording:
            return
        try:
            append(event.message)
        except Exception:
            # Runner isolates listener errors. Replay the missing tail at exit.
            retry_recording = True
            raise
        recorded += 1

    unsubscribe = runner.subscribe(observe)
    try:
        yield
    except BaseException:
        # Cancellation can interrupt event delivery after a tool receipt was committed.
        retry_recording = True
        raise
    finally:
        unsubscribe()
        if retry_recording:
            for message in runner.state.messages[recorded:]:
                append(message)
