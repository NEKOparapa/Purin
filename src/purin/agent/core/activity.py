"""Process-local observations shared by concurrent runners of the same service role."""

import asyncio
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import uuid4

from purin.agent.core.types import AgentContext, RunStatus, ToolDefinition
from purin.logging import get_log_context


@dataclass(slots=True)
class _Run:
    phase: Literal["running", "model", "tool"] = "running"
    tool: str | None = None


@dataclass(slots=True)
class _Event:
    id: int
    at: str
    type: str
    turn: int
    tool: str | None
    status: str | None
    prompt_chars: int | None


@dataclass(frozen=True, slots=True)
class RequestInput:
    id: str
    at: str
    run_id: str | None
    conversation: str | None
    user: str | None
    turn: int
    prompt: str
    tools: tuple[ToolDefinition, ...]

    def summary(self) -> dict[str, Any]:
        return {
            "id": self.id, "at": self.at, "turn": self.turn, "run_id": self.run_id,
            "conversation": self.conversation, "user": self.user,
        }


@dataclass(slots=True)
class RoleActivity:
    """All writes and snapshot reads happen on the service event loop."""

    _active: dict[object, _Run] = field(default_factory=dict)
    _events: deque[_Event] = field(default_factory=lambda: deque(maxlen=32))
    # Keep a bounded, process-local history. No messages, arguments or tool results.
    requests: deque[RequestInput] = field(default_factory=lambda: deque(maxlen=8))
    revision: int = 0

    def _record(
        self, event: str, turn: int, tool: str | None = None, status: str | None = None,
        *, prompt_chars: int | None = None,
    ) -> None:
        sequence = self._events[0].id + 1 if self._events else 1
        self._events.appendleft(
            _Event(sequence, datetime.now(UTC).isoformat(), event, turn, tool, status, prompt_chars)
        )

    def start(self, runner: object) -> None:
        self._active[runner] = _Run()
        self._record("agent_start", 0)

    @contextmanager
    def model_request(self, runner: object, turn: int, context: AgentContext) -> Iterator[None]:
        previous = self.requests[0] if self.requests else None
        tools = previous.tools if previous and context.tools == previous.tools else deepcopy(
            context.tools
        )
        if previous is None or previous.prompt != context.system_prompt or tools != previous.tools:
            self.revision += 1
        fields = get_log_context()
        self.requests.appendleft(RequestInput(
            uuid4().hex, datetime.now(UTC).isoformat(), fields.get("run_id"),
            fields.get("conversation_id"), fields.get("user_id"), turn,
            context.system_prompt, tools,
        ))
        self._active[runner].phase = "model"
        self._record("model_start", turn, prompt_chars=len(context.system_prompt))
        status: RunStatus = "error"
        try:
            yield
            status = "completed"
        except asyncio.CancelledError:
            status = "cancelled"
            raise
        finally:
            self._active[runner].phase = "running"
            self._record("model_end", turn, status=status)

    def summary(self, runner: object, turn: int, status: str) -> None:
        if status == "running":
            self._active[runner].phase = "model"
            self._record("summary_start", turn)
        else:
            self._active[runner].phase = "running"
            self._record("summary_end", turn, status="error" if status == "failed" else status)

    def tool_started(self, runner: object, turn: int, name: str) -> None:
        self._active[runner] = _Run("tool", name)
        self._record("tool_start", turn, name)

    def tool_finished(self, runner: object, turn: int, name: str, is_error: bool) -> None:
        # Runner also settles receipts for calls skipped after interruption.
        if self._active[runner].tool == name:
            self._active[runner] = _Run()
            self._record("tool_end", turn, name, "error" if is_error else "completed")

    def interrupted(self, turn: int) -> None:
        self._record("turn_interrupted", turn)

    def finish(self, runner: object, turn: int, status: RunStatus) -> None:
        self._active.pop(runner, None)
        self._record("agent_end", turn, status=status)

    def snapshot(self) -> dict[str, Any]:
        tools = sorted({run.tool for run in self._active.values() if run.tool is not None})
        phases = {run.phase for run in self._active.values()}
        phase = next((item for item in ("tool", "model", "running") if item in phases), "idle")
        return {
            "active_count": len(self._active),
            "model_count": sum(run.phase == "model" for run in self._active.values()),
            "phase": phase,
            "active_tools": tools,
            "last_event_at": self._events[0].at if self._events else None,
            "events": [asdict(event) for event in self._events],
        }

    def last_input(self) -> tuple[str, list[dict[str, Any]]] | None:
        if not self.requests:
            return None
        latest = self.requests[0]
        return latest.prompt, [asdict(tool) for tool in latest.tools]


class AgentActivity:
    def __init__(self, *, enabled: bool = True) -> None:
        self._enabled = enabled
        self._roles: dict[str, RoleActivity] = {}

    def _role(self, role_id: str) -> RoleActivity:
        if role_id not in self._roles:
            self._roles[role_id] = RoleActivity()
        return self._roles[role_id]

    def observe(self, role_id: str) -> RoleActivity | None:
        return self._role(role_id) if self._enabled else None

    def snapshot(self, role_id: str) -> dict[str, Any]:
        return self._role(role_id).snapshot()

    def last_input(self, role_id: str) -> tuple[str, list[dict[str, Any]]] | None:
        return self._role(role_id).last_input()

    def input_revision(self, role_id: str) -> int:
        return self._role(role_id).revision

    def requests(self, role_id: str) -> tuple[RequestInput, ...]:
        return tuple(self._role(role_id).requests)
