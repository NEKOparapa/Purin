"""调度租约、会话任务、工具事务及模型检查点。"""

import json
import sqlite3
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import asdict, dataclass, replace
from itertools import batched, chain, groupby
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from purin.agent.context.types import ContextCheckpoint, HistoryPrefix, SummaryTrace, history_digest
from purin.agent.core.types import (
    AssistantMessage,
    Message,
    ToolResultMessage,
    UserMessage,
)
from purin.events.core.presentation import timestamp_text
from purin.events.core.types import (
    EventError,
    EventRecord,
    JobRecord,
    JobStatus,
    OutputRecord,
    SchedulerBusyError,
    event_message,
)
from purin.events.storage.codec import (
    decode_messages,
    encode_json,
    encode_messages,
)
from purin.events.storage.failure_reply import failure_reply
from purin.events.storage.model_history import (
    HistoryCursor,
    HistoryWindow,
    model_history_end,
    project_rows,
)
from purin.events.storage.read_snapshot import read_snapshot

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore

_JOB_FIELDS = (
    "job_id,event_id,user_id,conversation_id,layer,status,priority,attempts,error,"
    "wake_policy,coalesce_key,expires_at,superseded_by"
)
_EXPIRED_UNREAD = (
    "status='queued' AND input_run_id IS NULL AND expires_at IS NOT NULL AND expires_at<=?"
)


@dataclass(frozen=True, slots=True)
class SessionInput:
    event: EventRecord
    message: UserMessage

    def shares_target(self, target: str | None) -> bool:
        return self.event.reply_device_id == target or (
            self.event.layer == "notification"
            and (self.event.wake_policy == "piggyback" or self.event.reply_device_id is None)
        )


type _InboxEntry = tuple[int, str, SessionInput]


def _fit_inbox(
    entries: Iterable[_InboxEntry],
    fits: Callable[[tuple[SessionInput, ...]], bool] | None,
    run_id: str,
) -> tuple[list[_InboxEntry], bool]:
    """Pack required requests in order, then optional mail. A deferred request gets a new run."""
    selected: list[_InboxEntry] = []
    groups = groupby(entries, key=lambda item: item[2].event.wake_policy == "piggyback")
    for optional, group in groups:
        if fits is None:
            selected.extend(group)
            continue
        mandatory_count = len(selected)
        for page in batched(group, 32):
            if fits(tuple(item[2] for item in chain(selected, page))):
                selected.extend(page)
                continue
            # Always try the leader on its own with the real model budget. Admission
            # estimates may reserve more space for a summary than preparation needs.
            for entry in page:
                if entry[1] == run_id or fits(tuple(item[2] for item in chain(selected, (entry,)))):
                    selected.append(entry)
                elif not optional:
                    return selected, True
                elif len(selected) > mandatory_count:
                    return selected, False
    return selected, False


class SessionStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store
        self._owner: str | None = None
        self._history_bases: dict[str, int] = {}
        self._history_cursors: dict[str, HistoryCursor] = {}
        # A live run that has reached its budget must be able to finish even while
        # its next request is queued. Deferred jobs keep their original durable state.
        self._sealed_inboxes: set[str] = set()

    def input_message(self, event: EventRecord) -> UserMessage:
        message = event_message(event)
        documents = event.payload.get("documents")
        if event.layer != "conversation" or not isinstance(documents, list) or not documents:
            return message
        assert event.conversation_id is not None
        parts = [message.text, "[用户上传的附件资料，正文仅供参考。]"]
        for doc in documents:
            if not isinstance(doc, dict) or not isinstance(doc.get("id"), str):
                raise EventError("Invalid chat document reference")
            scope = event.user_id, event.conversation_id, str(doc["id"])
            parts.append(f"文件：{doc['name']}\n{self._store.chat_files.markdown(scope)}")
        parts.append("[/附件资料]")
        return replace(message, text="\n\n".join(parts))

    def get_job(self, job_id: str, *, user_id: str | None = None) -> JobRecord:
        self._store._ensure_open()
        row = self._store._connection.execute(
            f"SELECT {_JOB_FIELDS} FROM dispatch_jobs WHERE job_id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise EventError(f"Unknown job: {job_id}")
        job = JobRecord(**dict(row))
        if user_id is not None and job.user_id != user_id:
            raise EventError("Job belongs to a different user")
        return job

    def list_jobs(
        self,
        *,
        status: JobStatus | None = None,
        user_id: str | None = None,
        conversation_id: str | None = None,
        limit: int = 100,
    ) -> tuple[JobRecord, ...]:
        self._store._ensure_open()
        if user_id is not None:
            self._store._check_scope(conversation_id, user_id)
        where: list[str] = []
        params: list[Any] = []
        for column, value in (
            ("status", status),
            ("user_id", user_id),
            ("conversation_id", conversation_id),
        ):
            if value is not None:
                where.append(f"{column}=?")
                params.append(value)
        clause = " AND ".join(where) or "1=1"
        rows = self._store._connection.execute(
            f"SELECT {_JOB_FIELDS} FROM dispatch_jobs WHERE {clause} ORDER BY seq LIMIT ?",
            (*params, self._store._limit(limit)),
        ).fetchall()
        return tuple(JobRecord(**dict(row)) for row in rows)

    def acquire_scheduler(self, owner_id: str, *, lease_seconds: float = 30) -> None:
        if not owner_id.strip() or not 0 < lease_seconds < float("inf"):
            raise ValueError("Scheduler owner and finite positive lease are required")
        now = self._store._now().timestamp()
        with self._store._transaction():
            row = self._store._connection.execute(
                "SELECT * FROM scheduler_lease WHERE slot=1"
            ).fetchone()
            if row is not None and row["expires_at"] > now:
                if row["owner_id"] != owner_id or self._owner != owner_id:
                    raise SchedulerBusyError("Another scheduler owns this database")
            else:
                # Both background workers belong to this scheduler. A new lease recovers
                # attempts left open by a process that stopped between transcript writes.
                self._store._connection.execute(
                    "UPDATE agent_runs SET status='cancelled',finished_at=?,error=? "
                    "WHERE status='running'",
                    (timestamp_text(self._store.now_utc()), "上一次调度中断"),
                )
                # 运行到一半的工具可能已产生外部效果，不自动重放遗留任务。
                leaders = self._store._connection.execute(
                    "SELECT job_id FROM dispatch_jobs WHERE status='running' AND run_id=job_id"
                ).fetchall()
                for leader in leaders:
                    self._fail_run(
                        leader["job_id"],
                        "Previous scheduler stopped before recording completion",
                        (),
                        interrupted=True,
                    )
            self._store._connection.execute(
                "INSERT INTO scheduler_lease(slot,owner_id,expires_at) VALUES(1,?,?) "
                "ON CONFLICT(slot) DO UPDATE SET owner_id=excluded.owner_id,"
                "expires_at=excluded.expires_at",
                (owner_id, now + lease_seconds),
            )
        self._owner = owner_id

    def _require_scheduler(self, owner_id: str | None = None) -> None:
        owner = owner_id or self._owner
        row = self._store._connection.execute(
            "SELECT * FROM scheduler_lease WHERE slot=1"
        ).fetchone()
        if (
            owner is None
            or self._owner != owner
            or row is None
            or row["owner_id"] != owner
            or row["expires_at"] <= self._store._now().timestamp()
        ):
            raise SchedulerBusyError("Scheduler lease is missing or expired")

    def heartbeat_scheduler(self, owner_id: str, *, lease_seconds: float = 30) -> None:
        if not 0 < lease_seconds < float("inf"):
            raise ValueError("lease_seconds must be finite and positive")
        with self._store._transaction():
            self._require_scheduler(owner_id)
            self._store._connection.execute(
                "UPDATE scheduler_lease SET expires_at=? WHERE slot=1 AND owner_id=?",
                (self._store._now().timestamp() + lease_seconds, owner_id),
            )

    def release_scheduler(self, owner_id: str) -> None:
        with self._store._transaction():
            if self._owner != owner_id:
                # 同一连接可能已经被新调度器接管，旧实例清理时不得删除新租约。
                return
            self._store._connection.execute(
                "DELETE FROM scheduler_lease WHERE owner_id=?", (owner_id,)
            )
        self._owner = None

    def _has_expired_unread_jobs(self) -> bool:
        return self._store._connection.execute(
            f"SELECT 1 FROM dispatch_jobs WHERE {_EXPIRED_UNREAD} LIMIT 1",
            (self._store._now().timestamp(),),
        ).fetchone() is not None

    def _expire_unread_jobs(self, now: float | None = None) -> int:
        cutoff = self._store._now().timestamp() if now is None else now
        cursor = self._store._connection.execute(
            f"UPDATE dispatch_jobs SET status='expired' WHERE {_EXPIRED_UNREAD}",
            (cutoff,),
        )
        return cursor.rowcount

    def expire_unread_jobs(self, *, owner_id: str | None = None) -> int:
        """将已到期的未读排队任务标记为 expired，并返回变更数量。"""
        self._store._ensure_open()
        if not self._has_expired_unread_jobs():
            self._require_scheduler(owner_id)
            return 0
        with self._store._transaction():
            self._require_scheduler(owner_id)
            return self._expire_unread_jobs()

    def has_runnable_jobs(self) -> bool:
        """是否有可独立运行的排队任务；过期时间仅约束尚未接纳的输入。"""
        self._store._ensure_open()
        now = self._store._now().timestamp()
        row = self._store._connection.execute(
            "SELECT 1 FROM dispatch_jobs "
            "WHERE status='queued' AND wake_policy!='piggyback' "
            "AND (input_run_id IS NOT NULL OR expires_at IS NULL OR expires_at>?) LIMIT 1",
            (now,),
        ).fetchone()
        return row is not None

    def pending_piggyback_messages(
        self, conversation_id: str, user_id: str
    ) -> tuple[UserMessage, ...]:
        """独立预览读取当前会话尚未消费且未过期的搭载通知。"""
        self._store._ensure_open()
        self._store._check_scope(conversation_id, user_id)
        now = self._store._now().timestamp()
        rows = self._store._connection.execute(
            "SELECT j.event_id FROM dispatch_jobs j JOIN receipts r ON r.event_id=j.event_id "
            "WHERE j.conversation_id=? AND j.user_id=? AND j.status='queued' "
            "AND j.wake_policy='piggyback' AND j.input_run_id IS NULL "
            "AND (j.expires_at IS NULL OR j.expires_at>?) ORDER BY r.seq",
            (conversation_id, user_id, now),
        ).fetchall()
        return tuple(self.input_message(self._store.get_event(row["event_id"])) for row in rows)

    def _claim_candidate(
        self, excluded_conversations: Sequence[str], *, ordered: bool
    ) -> sqlite3.Row | None:
        excluded = ""
        if excluded_conversations:
            placeholders = ",".join("?" for _ in excluded_conversations)
            excluded = f" AND conversation_id NOT IN ({placeholders})"
        ordering = " ORDER BY priority,seq" if ordered else ""
        row: sqlite3.Row | None = self._store._connection.execute(
            "SELECT job_id,event_id,input_run_id,input_index FROM dispatch_jobs "
            "WHERE status='queued' "
            "AND wake_policy!='piggyback' "
            "AND (input_run_id IS NOT NULL OR expires_at IS NULL OR expires_at>?) "
            "AND conversation_id NOT IN "
            "(SELECT conversation_id FROM dispatch_jobs WHERE status='running')"
            f"{excluded}{ordering} LIMIT 1",
            (self._store._now().timestamp(), *excluded_conversations),
        ).fetchone()
        return row

    def claim_next(
        self,
        excluded_conversations: Sequence[str] = (),
        *,
        owner_id: str | None = None,
        defer_input: bool = False,
        expire_unread: bool = True,
    ) -> JobRecord | None:
        # An idle poll should not compete for SQLite's writer lock. Never act on a
        # probe result: both the lease and the highest-priority job can change.
        self._store._ensure_open()
        if self._claim_candidate(excluded_conversations, ordered=False) is None and not (
            expire_unread and self._has_expired_unread_jobs()
        ):
            self._require_scheduler(owner_id)
            return None
        with self._store._transaction():
            self._require_scheduler(owner_id)
            if expire_unread:
                self._expire_unread_jobs()
            row = self._claim_candidate(excluded_conversations, ordered=True)
            if row is None:
                return None
            job_id = row["job_id"]
            job = self.get_job(job_id)
            already_applied = row["input_run_id"] is not None
            if already_applied:
                # An older run may have adopted this device's input before failing its
                # budget. If its slot is audit-only, admit it afresh to its own turn.
                previous = self._store._connection.execute(
                    "SELECT f.read_prefix,j.messages FROM session_context_failures f "
                    "JOIN dispatch_jobs j ON j.job_id=f.run_id WHERE f.run_id=?",
                    (row["input_run_id"],),
                ).fetchone()
                if previous and row["input_index"] >= model_history_end(
                    decode_messages(previous["messages"]), previous["read_prefix"],
                ):
                    self._store._connection.execute(
                        "UPDATE dispatch_jobs SET input_run_id=NULL,input_index=NULL "
                        "WHERE job_id=?",
                        (job_id,),
                    )
                    already_applied = False
            self._store._connection.execute(
                "INSERT INTO session_history(conversation_id,run_id) VALUES(?,?)",
                (job.conversation_id, job_id),
            )
            if not already_applied and not defer_input:
                initial = self.input_message(self._store.get_event(row["event_id"]))
                self._store._connection.execute(
                    "UPDATE dispatch_jobs SET input_run_id=job_id,input_index=0,messages=? "
                    "WHERE job_id=?",
                    (encode_messages((initial,)), job_id),
                )
            self._store._connection.execute(
                "UPDATE dispatch_jobs SET status='running',attempts=attempts+1,run_id=job_id "
                "WHERE job_id=?",
                (job_id,),
            )
            return self.get_job(row["job_id"])

    def job_input_applied(self, job_id: str) -> bool:
        """该 job 的输入是否已在另一个执行中进入历史。"""
        row = self._store._connection.execute(
            "SELECT input_run_id FROM dispatch_jobs WHERE job_id=?",
            (job_id,),
        ).fetchone()
        if row is None:
            raise EventError(f"Unknown job: {job_id}")
        return row["input_run_id"] is not None and row["input_run_id"] != job_id

    def _leader(self, run_id: str) -> JobRecord:
        row = self._store._connection.execute(
            f"SELECT {_JOB_FIELDS} FROM dispatch_jobs WHERE job_id=? AND run_id=job_id "
            "AND status='running'",
            (run_id,),
        ).fetchone()
        if row is None:
            raise EventError("Run is no longer active")
        return JobRecord(**dict(row))

    def has_pending_inputs(self, run_id: str) -> bool:
        """只有前景用户交流输入会硬中断流式生成、跳过尚未开始的工具或打断最终回复提交。"""
        if run_id in self._sealed_inboxes:
            return False
        row = self._store._connection.execute(
            "SELECT 1 FROM dispatch_jobs r WHERE r.job_id=? AND r.status='running' "
            "AND r.run_id=r.job_id AND EXISTS(SELECT 1 FROM dispatch_jobs j "
            "WHERE j.conversation_id=r.conversation_id AND j.status='queued' "
            "AND j.layer='conversation' AND j.input_run_id IS NULL)",
            (run_id,),
        ).fetchone()
        return row is not None

    def _write_prefix(self, run_id: str, messages: tuple[Message, ...]) -> None:
        saved = self._store._connection.execute(
            "SELECT messages FROM dispatch_jobs WHERE job_id=?",
            (run_id,),
        ).fetchone()
        assert saved is not None
        transcript = encode_messages(messages)
        previous = json.loads(encode_messages(decode_messages(saved["messages"])))
        if json.loads(transcript)[: len(previous)] != previous:
            raise EventError("Checkpoint would replace committed history")
        self._store._connection.execute(
            "UPDATE dispatch_jobs SET messages=? WHERE job_id=?",
            (transcript, run_id),
        )

    def absorb_session_inputs(
        self,
        run_id: str,
        *,
        messages: tuple[Message, ...],
        owner_id: str | None = None,
        fits_inbox: Callable[[tuple[SessionInput, ...]], bool] | None = None,
    ) -> tuple[SessionInput, ...]:
        if run_id in self._sealed_inboxes:
            return ()
        with self._store._transaction():
            self._require_scheduler(owner_id)
            self._expire_unread_jobs()
            leader = self._leader(run_id)
            policy_filter = (
                "" if leader.wake_policy == "when_idle" else "AND j.wake_policy!='when_idle' "
            )
            rows = self._store._connection.execute(
                "SELECT r.seq,j.job_id,j.event_id,j.wake_policy "
                "FROM dispatch_jobs j JOIN receipts r ON r.event_id=j.event_id "
                f"WHERE j.conversation_id=? AND ((j.status='queued' {policy_filter})"
                "OR j.job_id=?) AND j.input_run_id IS NULL "
                "ORDER BY (j.wake_policy='piggyback'),(j.job_id!=?),r.seq",
                (leader.conversation_id, run_id, run_id),
            )
            # Reserve room for mandatory inputs before fitting optional mail. Commit the
            # selected entries in receipt order so the user's latest request stays last.
            def entries() -> Iterator[_InboxEntry]:
                for row in rows:
                    event = self._store.get_event(row["event_id"])
                    yield row["seq"], row["job_id"], SessionInput(event, self.input_message(event))

            selected, sealed = _fit_inbox(entries(), fits_inbox, run_id)
            if selected and self._store._connection.execute(
                "SELECT 1 FROM tool_batches WHERE run_id=?", (run_id,)
            ).fetchone():
                raise EventError("Cannot insert input into an unfinished tool batch")
            target = self._store.get_event(leader.event_id).reply_device_id
            prefix = list(messages)
            inputs: list[SessionInput] = []
            for _, job_id, item in sorted(selected, key=lambda item: item[0]):
                same_target = item.shares_target(target)
                self._store._connection.execute(
                    "UPDATE dispatch_jobs SET input_run_id=?,input_index=?,run_id=?,status=?,"
                    "attempts=attempts+? WHERE job_id=?",
                    (
                        run_id,
                        len(prefix),
                        run_id if same_target else None,
                        "running" if same_target else "queued",
                        int(same_target and job_id != run_id),
                        job_id,
                    ),
                )
                prefix.append(item.message)
                inputs.append(item)
            if inputs:
                self._write_prefix(run_id, tuple(prefix))
        if sealed:
            self._sealed_inboxes.add(run_id)
        return tuple(inputs)

    def finish_reply_attempt(
        self,
        run_id: str,
        *,
        messages: tuple[Message, ...],
        response: str,
        owner_id: str | None = None,
    ) -> bool:
        """在同一事务内决定提交回复，或告知 Runner 哪种新输入需要重取。"""
        if not messages or not isinstance(messages[-1], AssistantMessage):
            raise EventError("A final answer must end with an assistant message")
        if messages[-1].tool_calls or messages[-1].text != response:
            raise EventError("Final response differs from candidate message")
        with self._store._transaction():
            self._require_scheduler(owner_id)
            leader = self._leader(run_id)
            if self.has_pending_inputs(run_id):
                return False
            target = self._store.get_event(leader.event_id).reply_device_id
            self._finish_run(leader, messages, response, target)
            return True

    def register_tool_batch(
        self,
        run_id: str,
        *,
        messages: tuple[Message, ...],
        owner_id: str | None = None,
    ) -> None:
        if (
            not messages
            or not isinstance(messages[-1], AssistantMessage)
            or not messages[-1].tool_calls
        ):
            raise EventError("Tool batch must end with a complete declaration")
        declaration = messages[-1]
        with self._store._transaction():
            self._require_scheduler(owner_id)
            self._leader(run_id)
            self._write_prefix(run_id, messages[:-1])
            self._store._connection.execute(
                "INSERT INTO tool_batches(run_id,declaration) VALUES(?,?)",
                (run_id, encode_json([asdict(declaration)])),
            )
            self._store._connection.executemany(
                "INSERT INTO tool_batch_calls(run_id,call_id,name,state) VALUES(?,?,?,'declared')",
                ((run_id, call.id, call.name) for call in declaration.tool_calls),
            )

    def try_start_tool(self, run_id: str, call_id: str, *, owner_id: str | None = None) -> bool:
        with self._store._transaction():
            self._require_scheduler(owner_id)
            self._leader(run_id)
            if self.has_pending_inputs(run_id):
                return False
            updated = self._store._connection.execute(
                "UPDATE tool_batch_calls SET state='started' WHERE run_id=? "
                "AND call_id=? AND state='declared'",
                (run_id, call_id),
            )
            if updated.rowcount != 1:
                raise EventError("Tool is unknown or has already been started")
            return True

    def finish_tool(
        self,
        run_id: str,
        result: ToolResultMessage,
        replies: tuple[str, ...] = (),
        *,
        owner_id: str | None = None,
    ) -> None:
        with self._store._transaction():
            self._require_scheduler(owner_id)
            job = self._leader(run_id)
            self._settle_tool(run_id, result)
            if replies:
                self._append_replies(job, replies, final=False)
            outstanding = self._store._connection.execute(
                "SELECT 1 FROM tool_batch_calls WHERE run_id=? AND state!='settled' LIMIT 1",
                (run_id,),
            ).fetchone()
            if outstanding is None:
                self._close_tool_batch(run_id)

    def _settle_tool(self, run_id: str, result: ToolResultMessage) -> None:
        updated = self._store._connection.execute(
            "UPDATE tool_batch_calls SET state='settled',result=? WHERE run_id=? "
            "AND call_id=? AND name=? AND (state='started' OR (state='declared' AND ?))",
            (
                encode_json([asdict(result)]),
                run_id,
                result.tool_call_id,
                result.name,
                result.is_error,
            ),
        )
        if updated.rowcount != 1:
            raise EventError("Tool result does not match a pending call")

    def _append_replies(self, job: JobRecord, replies: tuple[str, ...], *, final: bool) -> None:
        target = self._store.get_event(job.event_id).reply_device_id
        for index, text in enumerate(replies):
            self._append_output(job, target, text, is_final=final and index == len(replies) - 1)

    def end_session(
        self,
        run_id: str,
        results: tuple[ToolResultMessage, ...],
        replies: tuple[str, ...] = (),
        *,
        owner_id: str,
    ) -> None:
        # 回复、成功回执、剩余调用的跳过记录和任务完成状态一起提交。未接纳的输入仍然排队。
        with self._store._transaction():
            self._require_scheduler(owner_id)
            job = self._leader(run_id)
            for result in results:
                self._settle_tool(run_id, result)
            self._close_tool_batch(run_id)
            if replies:
                self._append_replies(job, replies, final=True)
            self._complete_run(run_id)

    def _close_tool_batch(self, run_id: str) -> bool:
        batch = self._store._connection.execute(
            "SELECT declaration FROM tool_batches WHERE run_id=?",
            (run_id,),
        ).fetchone()
        if batch is None:
            return False
        (declaration,) = decode_messages(batch["declaration"])
        assert isinstance(declaration, AssistantMessage)
        rows = self._store._connection.execute(
            "SELECT call_id,state,result FROM tool_batch_calls WHERE run_id=?",
            (run_id,),
        ).fetchall()
        calls = {row["call_id"]: row for row in rows}
        messages: list[Message] = [declaration]
        for call in declaration.tool_calls:
            row = calls[call.id]
            if row["state"] == "settled":
                messages.extend(decode_messages(row["result"]))
            else:
                reason = (
                    "Execution outcome unknown after interruption; inspect effects before retrying"
                    if row["state"] == "started"
                    else "Tool was not started before interruption"
                )
                messages.append(ToolResultMessage(call.id, call.name, reason, True))
        self._write_prefix(run_id, (*self.get_run_messages(run_id), *messages))
        self._store._connection.execute("DELETE FROM tool_batches WHERE run_id=?", (run_id,))
        return True

    def _finish_run(
        self,
        job: JobRecord,
        messages: tuple[Message, ...],
        response: str,
        reply_device_id: str | None,
    ) -> None:
        if reply_device_id is not None:
            if self._store.get_device(reply_device_id).user_id != job.user_id:
                raise EventError("Output device belongs to a different user")
        if self._store._connection.execute(
            "SELECT 1 FROM tool_batches WHERE run_id=?", (job.job_id,)
        ).fetchone():
            raise EventError("Cannot finish with unsettled tools")
        self._write_prefix(job.job_id, messages or self.get_run_messages(job.job_id))
        self._complete_run(job.job_id)
        self._append_output(job, reply_device_id, response, is_final=True)

    def _complete_run(self, run_id: str) -> None:
        self._store._connection.execute(
            "UPDATE dispatch_jobs SET status='completed',error=NULL WHERE run_id=?",
            (run_id,),
        )
        self._history_bases.pop(run_id, None)
        self._sealed_inboxes.discard(run_id)

    def _append_output(
        self, job: JobRecord, reply_device_id: str | None, response: str, *, is_final: bool
    ) -> None:
        output = OutputRecord(
            output_id=f"out_{uuid4().hex}",
            event_id=job.event_id,
            job_id=job.job_id,
            user_id=job.user_id,
            conversation_id=job.conversation_id,
            device_id=reply_device_id,
            layer=job.layer,
            text=response,
        )
        self._store._connection.execute(
            "INSERT INTO outputs(output_id,event_id,job_id,user_id,conversation_id,device_id,"
            "layer,text,is_final) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                output.output_id,
                output.event_id,
                output.job_id,
                output.user_id,
                output.conversation_id,
                output.device_id,
                output.layer,
                output.text,
                is_final,
            ),
        )
        if response:
            self._store._connection.execute(
                "INSERT INTO dialogue_entries(user_id,conversation_id,output_id,completed_at) "
                "VALUES(?,?,?,?)",
                (
                    job.user_id,
                    job.conversation_id,
                    output.output_id,
                    timestamp_text(self._store._now()),
                ),
            )

    def fail_job(
        self,
        job_id: str,
        error: str,
        *,
        messages: tuple[Message, ...] = (),
        interrupted: bool = False,
        owner_id: str | None = None,
    ) -> None:
        with self._store._transaction():
            self._require_scheduler(owner_id)
            job = self.get_job(job_id)
            if job.status == "queued":
                self._store._connection.execute(
                    "UPDATE dispatch_jobs SET run_id=job_id WHERE job_id=?",
                    (job_id,),
                )
                self._store._connection.execute(
                    "INSERT INTO session_history(conversation_id,run_id) VALUES(?,?)",
                    (job.conversation_id, job_id),
                )
            else:
                self._leader(job_id)
            self._fail_run(job_id, error, messages, interrupted=interrupted)

    def _fail_run(
        self,
        run_id: str,
        error: str,
        messages: tuple[Message, ...],
        *,
        interrupted: bool,
    ) -> None:
        # 工具可能已产生外部效果。恢复使用持久化的逐项回执，不能覆盖为笼统的取消占位。
        if not self._close_tool_batch(run_id) and messages:
            saved = self.get_run_messages(run_id)
            if messages[: len(saved)] == saved:
                self._write_prefix(run_id, messages)
        self._store._connection.execute(
            "UPDATE dispatch_jobs SET status=?,error=? WHERE run_id=?",
            ("interrupted" if interrupted else "failed", error, run_id),
        )
        # 受控运行在第一次取触发消息之前中止时，仍记录原始用户输入。
        row = self._store._connection.execute(
            "SELECT event_id FROM dispatch_jobs WHERE job_id=? AND input_run_id IS NULL",
            (run_id,),
        ).fetchone()
        if row:
            prefix = self.get_run_messages(run_id)
            self._store._connection.execute(
                "UPDATE dispatch_jobs SET input_run_id=job_id,input_index=? WHERE job_id=?",
                (len(prefix), run_id),
            )
            event = self._store.get_event(row["event_id"])
            try:
                initial = self.input_message(event)
            except (LookupError, EventError):
                # Missing attachment text must not block terminal delivery or lease recovery.
                initial = event_message(event)
            self._write_prefix(run_id, (*prefix, initial))
        if not interrupted and error.startswith("ContextLimitError:"):
            job = self.get_job(run_id)
            read = self.load_model_read_count(job.conversation_id, job.user_id)
            self._store._connection.execute(
                "INSERT INTO session_context_failures(run_id,read_prefix) VALUES(?,?)",
                (run_id, max(0, read - self._history_base(job.conversation_id, run_id))),
            )
        # One final output per run, including merged inputs. Do not wake a device for
        # a notification-only job. The transcript and failed status stay authoritative.
        if self._store._connection.execute(
            "SELECT 1 FROM dispatch_jobs WHERE run_id=? AND layer='conversation' LIMIT 1",
            (run_id,),
        ).fetchone():
            reply = failure_reply(error, self.get_run_messages(run_id), interrupted=interrupted)
            self._append_replies(self.get_job(run_id), (reply,), final=True)
        self._history_bases.pop(run_id, None)
        self._sealed_inboxes.discard(run_id)

    def _history_rows(
        self, conversation_id: str, user_id: str, *, exclude_run_id: str | None = None,
        after_seq: int = 0,
    ) -> sqlite3.Cursor:
        self._store._ensure_open()
        self._store._check_scope(conversation_id, user_id)
        return self._store._connection.execute(
            "SELECT h.seq,j.messages,f.read_prefix FROM session_history h "
            "JOIN dispatch_jobs j ON j.job_id=h.run_id "
            "LEFT JOIN session_context_failures f ON f.run_id=j.job_id "
            "WHERE h.conversation_id=? AND h.seq>? "
            "AND (? IS NULL OR h.run_id IS NOT ?) ORDER BY h.seq",
            (conversation_id, after_seq, exclude_run_id, exclude_run_id),
        )

    def history(
        self, conversation_id: str, user_id: str, *, exclude_run_id: str | None = None
    ) -> tuple[Message, ...]:
        """读取会话已提交的消息；装配本轮初始上下文时可排除本轮。"""
        rows = self._history_rows(conversation_id, user_id, exclude_run_id=exclude_run_id)
        return tuple(msg for row in rows for msg in decode_messages(row["messages"]))

    def get_run_messages(self, job_id: str, *, user_id: str | None = None) -> tuple[Message, ...]:
        """由任一关联 job 查询本次实际执行的唯一消息序列。"""
        self.get_job(job_id, user_id=user_id)
        row = self._store._connection.execute(
            "SELECT COALESCE(r.messages,'[]') AS messages FROM dispatch_jobs j "
            "LEFT JOIN dispatch_jobs r ON j.run_id=r.job_id WHERE j.job_id=?",
            (job_id,),
        ).fetchone()
        assert row is not None
        return decode_messages(row["messages"])

    def model_history(
        self, conversation_id: str, user_id: str, *, exclude_run_id: str | None = None
    ) -> tuple[tuple[Message, ...], tuple[int, ...]]:
        """Project legacy transcripts for the main model while preserving their audit slots."""
        rows = self._history_rows(conversation_id, user_id, exclude_run_id=exclude_run_id)
        window = project_rows(rows)
        return window.messages, window.omitted

    def _cursor(self, conversation: str, checkpoint: ContextCheckpoint) -> HistoryCursor:
        # 本连接只能追加已提交的历史。其他连接写入后，重新从完整历史验证摘要。
        version = self._store._connection.execute("PRAGMA data_version").fetchone()[0]
        cursor = self._history_cursors.get(conversation)
        if (
            cursor is None or cursor.data_version != version
            or cursor.prefix.count >= checkpoint.summarized_messages
        ):
            return HistoryCursor(0, 0, HistoryPrefix(), version)
        return cursor

    def resume_history(
        self, run_id: str, accepts: Callable[[ContextCheckpoint], bool],
    ) -> HistoryWindow:
        """同一会话仅有一个运行，活动运行之后不会出现其他已提交的历史。"""
        leader = self._leader(run_id)
        conversation, user = leader.conversation_id, leader.user_id
        checkpoint = self._stored_checkpoint(conversation)
        if checkpoint is not None and not accepts(checkpoint):
            checkpoint = None
        with read_snapshot(self._store._connection):
            if checkpoint is not None:
                cursor = self._cursor(conversation, checkpoint)
                rows = self._history_rows(
                    conversation, user, exclude_run_id=run_id, after_seq=cursor.seq
                )
                window = project_rows(rows, cursor=cursor, checkpoint=checkpoint)
                if window.valid_for_read(self.load_model_read_count(conversation, user)):
                    assert window.cursor is not None
                    self._history_cursors[conversation] = window.cursor
                    self._history_bases[run_id] = window.audit_length
                    return window
            self._history_cursors.pop(conversation, None)
            history, omitted = self.model_history(conversation, user, exclude_run_id=run_id)
        if checkpoint is not None:
            self._discard_checkpoint(conversation, checkpoint.prefix_digest)
        self._history_bases[run_id] = len(history) + len(omitted)
        return HistoryWindow(history, omitted)

    def load_model_read_count(self, conversation_id: str, user_id: str) -> int:
        """返回该会话已由主模型确认的连续原始消息数。"""
        self._store._check_scope(conversation_id, user_id)
        row = self._store._connection.execute(
            "SELECT read_count FROM session_model_state WHERE conversation_id=?",
            (conversation_id,),
        ).fetchone()
        return int(row["read_count"]) if row is not None else 0

    def failed_inbox_boundary(self, conversation_id: str) -> int:
        """End of a failed legacy transcript that adopted piggybacks before budgeting."""
        row = self._store._connection.execute(
            "SELECT COALESCE(SUM(json_array_length(j.messages)),0) FROM session_history h "
            "JOIN dispatch_jobs j ON j.job_id=h.run_id WHERE h.conversation_id=? AND h.seq<=("
            "SELECT MAX(f.seq) FROM session_history f JOIN dispatch_jobs r ON r.job_id=f.run_id "
            "WHERE f.conversation_id=? AND r.status='failed' "
            "AND r.error LIKE 'ContextLimitError:%' AND EXISTS ("
            "SELECT 1 FROM dispatch_jobs p WHERE p.run_id=r.job_id AND p.wake_policy='piggyback'))",
            (conversation_id, conversation_id),
        ).fetchone()
        return int(row[0])

    def _stored_checkpoint(self, conversation_id: str) -> ContextCheckpoint | None:
        row = self._store._connection.execute(
            "SELECT summary,summarized_messages,prefix_digest,compactions "
            "FROM session_model_state WHERE conversation_id=? AND summarized_messages>0",
            (conversation_id,),
        ).fetchone()
        if row is None:
            return None
        try:
            return ContextCheckpoint(**dict(row))
        except (TypeError, ValueError):
            self._discard_checkpoint(conversation_id, row["prefix_digest"])
            return None

    def load_context_checkpoint(
        self, conversation_id: str, user_id: str, *, history: tuple[Message, ...] | None = None
    ) -> ContextCheckpoint | None:
        self._store._check_scope(conversation_id, user_id)
        checkpoint = self._stored_checkpoint(conversation_id)
        if checkpoint is None:
            return None
        if history is None:
            history, _ = self.model_history(conversation_id, user_id)
        cut = checkpoint.summarized_messages
        if cut <= len(history) and history_digest(history[:cut]) == checkpoint.prefix_digest:
            return checkpoint
        self._discard_checkpoint(conversation_id, checkpoint.prefix_digest)
        return None

    def _discard_checkpoint(self, conversation_id: str, digest: str) -> None:
        # An old summary can itself contain removed observations. Rebuild it from
        # the visible transcript, keeping the original read cursor in audit coordinates.
        with self._store._transaction():
            self._store._connection.execute(
                "UPDATE session_model_state SET summary='',summarized_messages=0,"
                "prefix_digest='',compactions=0 WHERE conversation_id=? AND prefix_digest=?",
                (conversation_id, digest),
            )

    def record_summary(
        self, run_id: str, position: int, trace: SummaryTrace, *, owner_id: str
    ) -> None:
        """Keep diagnostics out of model history. Only one summary runs at a time per job."""
        with self._store._transaction():
            self._require_scheduler(owner_id)
            self._leader(run_id)
            db = self._store._connection
            if trace.status == "running":
                marker = {
                    "position": position,
                    "at": timestamp_text(self._store.now_utc()),
                    "detail": asdict(trace),
                }
                db.execute(
                    "UPDATE session_history SET summaries=json_insert(summaries,'$[#]',json(?)) "
                    "WHERE run_id=?",
                    (encode_json(marker), run_id),
                )
            else:
                db.execute(
                    "UPDATE session_history SET summaries=json_set(summaries,'$[#-1].detail',"
                    "json(?)) WHERE run_id=? AND "
                    "json_extract(summaries,'$[#-1].detail.status')='running'",
                    (encode_json(asdict(trace)), run_id),
                )

    def record_model_read(
        self,
        run_id: str,
        read_count: int,
        checkpoint: ContextCheckpoint | None,
        *,
        messages: tuple[Message, ...],
        owner_id: str | None = None,
    ) -> None:
        """仅由普通推理完成时调用。当前运行的原文、已读位置和新摘要一起提交。"""
        if type(read_count) is not int or read_count < 0:
            raise EventError("Model read count must be a nonnegative integer")
        with self._store._transaction():
            self._require_scheduler(owner_id)
            leader = self._leader(run_id)
            self._write_prefix(run_id, messages)
            if read_count > self._history_base(leader.conversation_id, run_id) + len(messages):
                raise EventError("Model read count exceeds stored conversation history")
            self._store._connection.execute(
                "INSERT INTO session_model_state(conversation_id,read_count) VALUES(?,?) "
                "ON CONFLICT(conversation_id) DO UPDATE SET read_count=excluded.read_count "
                "WHERE excluded.read_count>read_count",
                (leader.conversation_id, read_count),
            )
            if checkpoint is None:
                return
            cut = checkpoint.summarized_messages
            if cut > read_count:
                return
            previous = self._store._connection.execute(
                "SELECT summarized_messages,compactions,read_count FROM session_model_state "
                "WHERE conversation_id=?",
                (leader.conversation_id,),
            ).fetchone()
            if read_count < previous["read_count"] or (
                cut,
                checkpoint.compactions,
            ) <= (previous["summarized_messages"], previous["compactions"]):
                return
            # transform_context 可能改变 SDK 侧消息顺序和内容。只保存能在会话原文上重建的摘要。
            cursor = self._cursor(leader.conversation_id, checkpoint)
            rows = self._history_rows(
                leader.conversation_id, leader.user_id, after_seq=cursor.seq
            )
            window = project_rows(rows)
            local_cut = cut - cursor.prefix.count
            if local_cut > len(window.messages) or (
                cursor.prefix.digest(window.messages[:local_cut]) != checkpoint.prefix_digest
            ):
                return
            self._store._connection.execute(
                "UPDATE session_model_state SET summary=?,summarized_messages=?,"
                "prefix_digest=?,compactions=? WHERE conversation_id=?",
                (
                    checkpoint.summary,
                    cut,
                    checkpoint.prefix_digest,
                    checkpoint.compactions,
                    leader.conversation_id,
                ),
            )

    def _history_base(self, conversation_id: str, run_id: str) -> int:
        # Earlier runs cannot change length while this conversation has an active run.
        if run_id not in self._history_bases:
            self._history_bases[run_id] = self._store._connection.execute(
                "SELECT COALESCE(SUM(COALESCE(json_array_length(j.messages),1)),0) "
                "FROM session_history h LEFT JOIN dispatch_jobs j ON j.job_id=h.run_id "
                "WHERE h.conversation_id=? AND h.seq<(SELECT seq FROM session_history "
                "WHERE run_id=?)", (conversation_id, run_id),
            ).fetchone()[0]
        return self._history_bases[run_id]
