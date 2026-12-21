"""Account-scoped transcripts of background agent attempts."""

import asyncio
import hashlib
import json
import sqlite3
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, replace
from typing import TYPE_CHECKING, Literal

from purin.agent import AssistantMessage, Message
from purin.events.core.presentation import timestamp_text
from purin.events.core.types import EventInput
from purin.events.storage.audit import redact_audit_value
from purin.events.storage.codec import encode_json
from purin.memory.security import redact

if TYPE_CHECKING:
    from purin.events.storage.repositories.perception_agent import IndexedActivity
    from purin.events.storage.sqlite import SQLiteStore

_TOOL_RUN_PREFIX = "background:"


def _history_receipt(content: str) -> str:
    """Keep counts, never duplicate personal excerpts or validation errors in the audit log."""
    try:
        result = json.loads(content)
        return encode_json(
            {
                **{layer + "_hits": len(result.get(layer, []))
                   for layer in ("conversation", "perception", "notification", "record")},
                "chat_context": sum(
                    len(item.get("following", [])) for item in result.get("conversation", [])
                ),
            }
        )
    except (ValueError, TypeError, KeyError, AttributeError):
        return "[历史查询结果已隐藏]"


class AgentRun:
    def __init__(self, store: "SQLiteStore", run_id: int, owner_id: str | None) -> None:
        self._store = store
        self._id = run_id
        self._owner_id = owner_id
        self._seq = 0
        self._read_position = 0
        self._receipt_ids: set[int] = set()
        self._support_receipts = False
        self._publication: str | None = None

    @property
    def tool_run_id(self) -> str:
        return f"{_TOOL_RUN_PREFIX}{self._id}"

    def require_owner(self) -> None:
        if self._owner_id is not None:
            self._store.sessions._require_scheduler(self._owner_id)

    def pending_tool_receipts(
        self, source_conversation: str | None = None,
    ) -> tuple[str, ...]:
        """Read account-scoped results. Support receives results for its own room."""
        db = self._store._connection
        contents: list[str] = []
        with self._store._transaction():
            self.require_owner()
            rows = db.execute(
                "SELECT t.id,t.content,current.agent AS agent "
                "FROM agent_tool_receipts t "
                "JOIN agent_runs original ON original.id=t.origin_run_id "
                "JOIN agent_runs current ON current.user_id=original.user_id "
                "AND current.agent=original.agent "
                "WHERE current.id=? AND current.status='running' AND t.delivered_to IS NULL "
                "AND (current.agent!='support' OR json_extract(t.content,'$.conversation_id')=?) "
                "ORDER BY t.id LIMIT 8", (self._id, source_conversation),
            ).fetchall()
            for row in rows:
                if row["agent"] == "memory":
                    db.execute(
                        "UPDATE agent_tool_receipts SET first_reader=?,delivered_to=? WHERE id=?",
                        (self._id, self._id, row["id"]),
                    )
                else:
                    self._support_receipts = row["agent"] == "support"
                    self._receipt_ids.add(row["id"])
                contents.append(row["content"])
        return tuple(contents)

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
                    (via, redact_audit_value(activity.line), self._read_position + index,
                     self._id, activity.seq)
                    for index, activity in enumerate(activities)
                ),
            )
        self._read_position += len(activities)

    def append(self, message: Message, perception_batch_text: str | None = None) -> None:
        if isinstance(message, AssistantMessage):
            # Provider replay data can duplicate the text or contain private reasoning.
            message = replace(message, provider_data={})
        data = asdict(message)
        if perception_batch_text is not None:
            # Keep the activity block separate from the daily note, blackboard and tool receipts.
            data["perception_batch_text"] = perception_batch_text
        if data.get("name") == "user_inbox_read" and not data.get("is_error"):
            data["content"] = "[为你查询结果已隐藏]"
        if data.get("name") == "event_query":
            data["content"] = _history_receipt(data["content"])
        for call in data.get("tool_calls", ()):
            if call["name"] == "event_query":
                call["arguments"] = {"query": "[历史查询参数已隐藏]"}
            if call["name"] in {"user_inbox_write", "user_inbox_edit"} and (
                "content" in call["arguments"]
            ):
                call["arguments"]["content"] = "[为你资料正文已隐藏]"
            if call["name"] == "support_prepare" and "content" in call["arguments"]:
                call["arguments"]["content"] = "[附件正文保存在支援材料中]"
            if call["name"] == "ConnectorCredentialSave" and "values" in call["arguments"]:
                call["arguments"]["values"] = "[敏感信息已隐藏]"
        payload = encode_json(redact_audit_value(data))
        with self._store._transaction():
            self.require_owner()
            inserted = self._store._connection.execute(
                "INSERT INTO agent_run_messages(run_id,seq,occurred_at,message) "
                "SELECT id,?,?,? FROM agent_runs WHERE id=? AND status='running'",
                (self._seq + 1, timestamp_text(self._store.now_utc()), payload, self._id),
            )
            if not inserted.rowcount:
                raise RuntimeError("Agent run has already finished")
            # The first valid response proves the model received this exact snapshot.
            # Commit with the transcript, before any subsequent tool can have effects.
            acknowledge = self._support_receipts and isinstance(message, AssistantMessage)
            if acknowledge:
                self._store._connection.executemany(
                    "UPDATE agent_tool_receipts SET first_reader=?,delivered_to=? "
                    "WHERE id=? AND delivered_to IS NULL",
                    ((self._id, self._id, receipt) for receipt in self._receipt_ids),
                )
        if acknowledge:
            self._receipt_ids.clear()
            self._support_receipts = False
        self._seq += 1


class AgentRunStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def memory_attempted(self, user: str, channel: str, batch_key: str) -> bool:
        return self._store._connection.execute(
            "SELECT 1 FROM agent_runs WHERE user_id=? AND agent='memory' AND channel=? "
            "AND batch_key=? LIMIT 1", (user, channel, batch_key),
        ).fetchone() is not None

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

    @contextmanager
    def track(
        self,
        user: str,
        agent: Literal["perception", "memory", "support"],
        channel: str,
        *,
        batch_key: str | None = None,
        owner_id: str | None = None,
        commit_progress: Callable[[], None] | None = None,
        start_progress: Callable[[], None] | None = None,
        on_created: Callable[[int], None] | None = None,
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
            if on_created is not None:
                on_created(run_id)
            if start_progress is not None:
                start_progress()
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
