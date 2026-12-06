"""Account-scoped transcripts of background agent attempts."""

import asyncio
import hashlib
import sqlite3
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, replace
from typing import TYPE_CHECKING, Any, Literal

from purin.agent import AssistantMessage, Message
from purin.events.core.presentation import timestamp_text
from purin.events.core.types import EventInput
from purin.events.storage.codec import encode_json
from purin.memory.security import contains_secret, redact

if TYPE_CHECKING:
    from purin.events.storage.repositories.perception_agent import IndexedActivity
    from purin.events.storage.sqlite import SQLiteStore

_TOOL_RUN_PREFIX = "background:"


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
    def __init__(self, store: "SQLiteStore", run_id: int, owner_id: str | None) -> None:
        self._store = store
        self._id = run_id
        self._owner_id = owner_id
        self._seq = 0
        self._read_position = 0
        self._receipt_ids: set[int] = set()
        self._publication: str | None = None

    @property
    def tool_run_id(self) -> str:
        return f"{_TOOL_RUN_PREFIX}{self._id}"

    def require_owner(self) -> None:
        if self._owner_id is not None:
            self._store.sessions._require_scheduler(self._owner_id)

    def pending_tool_receipts(
        self, source_conversation: str | None = None,
    ) -> tuple[str | None, tuple[str, ...]]:
        """Read this agent's next results and resolve their shared conversation with the input."""
        db = self._store._connection
        contents: list[str] = []
        with self._store._transaction():
            self.require_owner()
            rows = db.execute(
                "SELECT t.id,t.content,json_extract(t.content,'$.conversation_id') AS room, "
                "t.first_reader, current.agent='memory' AND current.batch_key IS NOT NULL AS pin, "
                "first.channel=current.channel AND first.batch_key=current.batch_key AS same_batch,"
                "EXISTS(SELECT 1 FROM agent_runs prior WHERE prior.user_id=current.user_id "
                "AND prior.agent=current.agent AND prior.channel=current.channel "
                "AND prior.batch_key=current.batch_key AND prior.id<current.id) AS retry "
                "FROM agent_tool_receipts t "
                "JOIN agent_runs original ON original.id=t.origin_run_id "
                "JOIN agent_runs current ON current.user_id=original.user_id "
                "AND current.agent=original.agent "
                "LEFT JOIN agent_runs first ON first.id=t.first_reader "
                "WHERE current.id=? AND current.status='running' AND t.delivered_to IS NULL "
                "ORDER BY t.id LIMIT 8", (self._id,),
            ).fetchall()
            for row in rows:
                # Preserve arrival order if a different batch still owns the oldest result.
                if row["first_reader"] is not None and not row["same_batch"]:
                    break
                if row["pin"] and row["first_reader"] is None:
                    # A retry replays the original inputs. Attaching a newly arrived receipt
                    # could reuse the previous attempt's action ID for genuinely new work.
                    if row["retry"]:
                        break
                    db.execute(
                        "UPDATE agent_tool_receipts SET first_reader=? WHERE id=?",
                        (self._id, row["id"]),
                    )
                if row["room"] != source_conversation:
                    source_conversation = None
                self._receipt_ids.add(row["id"])
                contents.append(row["content"])
        return source_conversation, tuple(contents)

    def stage_perception_publication(self, document: str) -> None:
        self._publication = document

    def _commit_results(self) -> None:
        if self._publication is not None:
            self._store._connection.execute(
                "INSERT INTO perception_daily_publications(user_id,run_id,document) "
                "SELECT user_id,id,? FROM agent_runs WHERE id=? AND agent='perception'",
                (self._publication, self._id),
            )
        self._store._connection.executemany(
            "UPDATE agent_tool_receipts SET delivered_to=? WHERE id=? AND delivered_to IS NULL",
            ((self._id, receipt_id) for receipt_id in self._receipt_ids),
        )

    def record_reads(
        self, via: Literal["batch", "tool"], activities: Sequence["IndexedActivity"]
    ) -> None:
        """Snapshot each source when it is submitted in a perception model request."""
        if not activities:
            return
        with self._store._transaction():
            self._store._connection.executemany(
                "INSERT INTO perception_run_reads(run_id,activity_seq,via,text,position) "
                "SELECT r.id,i.seq,?,?,? FROM agent_runs r JOIN activity_items i "
                "ON i.user_id=r.user_id WHERE r.id=? AND r.status='running' "
                "AND r.agent='perception' AND i.seq=? "
                "ON CONFLICT(run_id,activity_seq,via) DO NOTHING",
                (
                    (via, _redacted(activity.line), self._read_position + index,
                     self._id, activity.seq)
                    for index, activity in enumerate(activities)
                ),
            )
        self._read_position += len(activities)

    def append(self, message: Message) -> None:
        if isinstance(message, AssistantMessage):
            # Provider replay data can duplicate the text or contain private reasoning.
            message = replace(message, provider_data={})
        data = asdict(message)
        for call in data.get("tool_calls", ()):
            if call["name"] == "ConnectorCredentialSave" and "values" in call["arguments"]:
                call["arguments"]["values"] = "[敏感信息已隐藏]"
        payload = encode_json(_redacted(data))
        with self._store._transaction():
            self.require_owner()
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

    def unfinished_memory_receipt_batch(self, user: str) -> tuple[str, str] | None:
        """Identify a pending retry even if its source was archived or its plan changed."""
        row = self._store._connection.execute(
            "SELECT first.channel,first.batch_key FROM agent_tool_receipts t "
            "JOIN agent_runs origin ON origin.id=t.origin_run_id "
            "LEFT JOIN agent_runs first ON first.id=t.first_reader "
            "WHERE origin.user_id=? AND origin.agent='memory' AND t.delivered_to IS NULL "
            "ORDER BY t.id LIMIT 1", (user,),
        ).fetchone()
        return (row[0], row[1]) if row is not None and row[0] is not None else None

    def tool_origin(self, user: str, run_id: str | None) -> sqlite3.Row | None:
        if not run_id or not run_id.startswith(_TOOL_RUN_PREFIX):
            return None
        origin: sqlite3.Row | None = self._store._connection.execute(
            "SELECT id,agent,channel,batch_key,status FROM agent_runs WHERE user_id=? AND id=?",
            (user, run_id.removeprefix(_TOOL_RUN_PREFIX)),
        ).fetchone()
        if origin is None or run_id != f"{_TOOL_RUN_PREFIX}{origin['id']}":
            raise LookupError("找不到本账号的后台 Agent 运行")
        return origin

    def action_resource(
        self, user: str, run_id: str | None, call_id: str | None,
        request: object, new_id: str,
    ) -> str:
        """Reuse an earlier attempt's matching action inside the resource creation transaction."""
        origin = self.tool_origin(user, run_id)
        if origin is None:
            return new_id
        if origin["status"] != "running":
            raise ValueError("后台 Agent 运行已结束")
        if origin["batch_key"] is None:
            return new_id
        if not call_id:
            raise ValueError("A background tool call identifier is required")
        db = self._store._connection
        digest = hashlib.sha256(encode_json(request).encode()).hexdigest()
        repeated = db.execute(
            "SELECT fingerprint,resource_id FROM background_action_calls "
            "WHERE run_id=? AND call_id=?", (origin["id"], call_id),
        ).fetchone()
        if repeated is not None:
            if repeated["fingerprint"] != digest:
                raise ValueError("Tool call identifier was reused with different input")
            return str(repeated["resource_id"])
        # Model call IDs can change on retry. Match the nth identical action in this
        # attempt to the nth in previous attempts; an intentional second call stays distinct.
        occurrence = db.execute(
            "SELECT COUNT(*) FROM background_action_calls WHERE run_id=? AND fingerprint=?",
            (origin["id"], digest),
        ).fetchone()[0]
        prior = db.execute(
            "SELECT a.resource_id FROM agent_runs r "
            "JOIN background_action_calls a ON a.run_id=r.id "
            "WHERE r.user_id=? AND r.agent=? AND r.channel=? AND r.batch_key=? "
            "AND a.fingerprint=? AND a.occurrence=? LIMIT 1",
            (user, origin["agent"], origin["channel"], origin["batch_key"], digest, occurrence),
        ).fetchone()
        resource = str(prior[0]) if prior is not None else new_id
        db.execute(
            "INSERT INTO background_action_calls(run_id,call_id,fingerprint,occurrence,resource_id)"
            " VALUES(?,?,?,?,?)", (origin["id"], call_id, digest, occurrence, resource),
        )
        return resource

    def deliver_tool_receipt(
        self, user: str, run_id: str | None, call_id: str | None, event: EventInput
    ) -> bool:
        """Route in the tool's transaction and report whether it queued a new main notification."""
        origin = self.tool_origin(user, run_id)
        if origin is None:
            return not self._store._append_event(event).duplicate
        content = encode_json({
            "run_id": run_id, "channel": origin["channel"],
            "conversation_id": event.conversation_id, "call_id": call_id,
            "type": event.type, "id": event.correlation_id,
            "occurred_at": timestamp_text(event.occurred_at), "result": event.payload,
        })
        self._store._connection.execute(
            "INSERT INTO agent_tool_receipts(origin_run_id,content) VALUES(?,?)",
            (origin["id"], content),
        )
        return False

    def has_record_actions(self, user: str, channel: str, batch_key: str) -> bool:
        return self._store._connection.execute(
            "SELECT 1 FROM agent_runs r JOIN background_action_calls a ON a.run_id=r.id "
            "WHERE r.user_id=? AND r.agent='memory' AND r.channel=? AND r.batch_key=? LIMIT 1",
            (user, channel, batch_key),
        ).fetchone() is not None

    @contextmanager
    def track(
        self,
        user: str,
        agent: Literal["perception", "memory"],
        channel: str,
        *, batch_key: str | None = None, owner_id: str | None = None,
        commit_progress: Callable[[], None] | None = None,
    ) -> Iterator[AgentRun]:
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            run_id = self._store._connection.execute(
                "INSERT INTO agent_runs(user_id,agent,channel,started_at,batch_key) "
                "VALUES(?,?,?,?,?)", (user, agent, channel, timestamp_text(self._store.now_utc()),
                                      batch_key),
            ).lastrowid
        assert run_id is not None
        run = AgentRun(self._store, run_id, owner_id)

        def finish(status: str, error: str | None = None) -> bool:
            return bool(self._store._connection.execute(
                "UPDATE agent_runs SET status=?,error=?,finished_at=? "
                "WHERE id=? AND status='running'",
                (status, error, timestamp_text(self._store.now_utc()), run_id),
            ).rowcount)

        try:
            yield run
            with self._store._transaction():
                run.require_owner()
                if not finish("completed"):
                    # A transcript-only observer may close after another scheduler took over.
                    if batch_key is None and commit_progress is None:
                        return
                    raise RuntimeError("Agent run has already finished")
                if commit_progress is not None:
                    commit_progress()
                run._commit_results()
        except BaseException as exc:
            try:
                with self._store._transaction():
                    if isinstance(exc, asyncio.CancelledError):
                        finish("cancelled")
                    else:
                        finish("failed", redact(f"{type(exc).__name__}: {exc}")[:2000])
            except Exception as record_error:
                # A closed or unavailable store leaves the attempt to scheduler lease recovery.
                exc.add_note(f"Could not persist the attempt status: {type(record_error).__name__}")
            raise
