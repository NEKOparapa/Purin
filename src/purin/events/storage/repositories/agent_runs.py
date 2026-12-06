"""Account-scoped transcripts of background agent attempts."""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, replace
from typing import TYPE_CHECKING, Any, Literal

from purin.agent import AssistantMessage, Message
from purin.events.core.presentation import timestamp_text
from purin.events.storage.codec import encode_json
from purin.memory.security import contains_secret, redact

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


def _redacted(value: Any) -> Any:
    if isinstance(value, str):
        return redact(value) if contains_secret(value) else value
    if isinstance(value, dict):
        return {
            key: "[敏感信息已隐藏]" if contains_secret(f"{key}=") else _redacted(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_redacted(item) for item in value]
    return value


class AgentRun:
    def __init__(self, store: "SQLiteStore", run_id: int) -> None:
        self._store = store
        self._id = run_id
        self._seq = 0

    def append(self, message: Message) -> None:
        if isinstance(message, AssistantMessage):
            # Provider replay data can duplicate the text or contain private reasoning.
            message = replace(message, provider_data={})
        payload = encode_json(_redacted(asdict(message)))
        with self._store._transaction():
            inserted = self._store._connection.execute(
                "INSERT INTO agent_run_messages(run_id,seq,occurred_at,message) "
                "SELECT id,?,?,? FROM agent_runs WHERE id=? AND status='running'",
                (self._seq + 1, timestamp_text(self._store.now_utc()), payload, self._id),
            )
            if not inserted.rowcount:
                raise RuntimeError("Agent run has already finished")
        self._seq += 1


class AgentRunStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    @contextmanager
    def track(
        self,
        user: str,
        agent: Literal["perception", "memory"],
        channel: str,
        *,
        deferred: type[Exception] | None = None,
    ) -> Iterator[AgentRun]:
        with self._store._transaction():
            run_id = self._store._connection.execute(
                "INSERT INTO agent_runs(user_id,agent,channel,started_at) VALUES(?,?,?,?)",
                (user, agent, channel, timestamp_text(self._store.now_utc())),
            ).lastrowid
        assert run_id is not None
        status = "completed"
        error = None
        try:
            yield AgentRun(self._store, run_id)
        except asyncio.CancelledError:
            status = "cancelled"
            raise
        except BaseException as exc:
            status = "deferred" if deferred is not None and isinstance(exc, deferred) else "failed"
            error = redact(f"{type(exc).__name__}: {exc}")[:2000]
            raise
        finally:
            with self._store._transaction():
                self._store._connection.execute(
                    "UPDATE agent_runs SET status=?,error=?,finished_at=? "
                    "WHERE id=? AND status='running'",
                    (status, error, timestamp_text(self._store.now_utc()), run_id),
                )
